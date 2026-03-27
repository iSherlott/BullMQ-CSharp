# BullMQ.Net

Biblioteca .NET 8 (C#) para publicar e consumir jobs em Redis usando um schema compatível com Bull/BullMQ.

Inclui:
- Publicação (`Publisher<T>`) com `delay`, `attempts` (retry) e opções padrão.
- Consumo (`Consumer<T>`) com `ack` (complete) e `retry` (requeue até estourar `attempts`).
- Scheduler (`BullMqScheduler`) para promover jobs atrasados e recuperar “stalled”.
- Registros “UI-friendly” (bull-board): campos como `opts`, `data`, `stacktrace`, `returnvalue` sempre ficam JSON válidos.
- Utilitário `BullMQ.Net.RepairTool` para reparar jobs antigos com JSON inválido (sem apagar dados).

> Observação: o payload do job é armazenado como string JSON. Se você publicar algo que não seja JSON válido, a lib salva como *string JSON* (ex.: `"{invalid"`) para não quebrar `JSON.parse` em dashboards.

## Instalação

### Via ProjectReference (recomendado)

No seu `.csproj`:

```xml
<ItemGroup>
	<ProjectReference Include="..\BullMQ.Net\BullMQ.Net.csproj" />
</ItemGroup>
```

### Via NuGet (quando/publicado)

```bash
dotnet add package BullMQ.Net
```

## Uso em outro projeto

### 1) Configuração (`appsettings.json`)

Crie um `appsettings.json` (ou use o `appsettings.local.json` para overrides locais):

```json
{
	"BullMQ": {
		"Redis": {
			"Host": "localhost",
			"Port": 6379,
			"Db": 0,
			"Password": "",
			"Ssl": false,
			"KeyPrefix": "bull"
		},
		"DefaultOptions": {
			"attempts": 3,
			"removeOnComplete": false,
			"removeOnFail": false,
			"delay": 0
		}
	}
}
```

Carregue assim:

```csharp
using BullMQ.Net.Core;

var options = BullMqConfiguration.LoadFromAppSettings();
```

O loader procura primeiro no diretório de saída do app (`AppContext.BaseDirectory`) e depois no diretório atual.

### 2) Publicar job

O tipo `T` deve ser uma **interface**, e deve existir **exatamente uma** classe concreta carregada no AppDomain que implemente essa interface (isso é usado para desserialização no consumer).

```csharp
using BullMQ.Net;
using BullMQ.Net.Core;

public interface IUserCreated
{
		string UserId { get; }
		string Email { get; }
}

public sealed class UserCreated : IUserCreated
{
		public required string UserId { get; init; }
		public required string Email { get; init; }
}

var options = BullMqConfiguration.LoadFromAppSettings();
var publisher = new Publisher<IUserCreated>(options);

var jobId = await publisher.PublishAsync(
		queue: "notification_queue",
		payload: new UserCreated { UserId = "123", Email = "user@example.com" },
		name: null // null/empty => "default"
);

Console.WriteLine($"Published job id: {jobId}");
```

### 3) Consumir job (com scheduler)

Para suporte a `delay` e recuperação de stalled, rode o `BullMqScheduler` junto do consumer:

```csharp
using BullMQ.Net;
using BullMQ.Net.Core;
using BullMQ.Net.Interfaces;
using BullMQ.Net.Models;
using BullMQ.Net.Redis;

public sealed class UserCreatedHandler : IJobHandler<IUserCreated>
{
		public Task HandleAsync(IUserCreated payload, JobContext context, CancellationToken ct)
		{
				Console.WriteLine($"Handling job {context.JobId}: user={payload.UserId} email={payload.Email}");
				return Task.CompletedTask;
		}
}

var queue = "notification_queue";
var options = BullMqConfiguration.LoadFromAppSettings();
var store = new RedisStore(options);

var scheduler = new BullMqScheduler(store);
var consumer = new Consumer<IUserCreated>(store);
var handler = new UserCreatedHandler();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var schedulerTask = scheduler.RunAsync(
		queue: queue,
		promoteInterval: TimeSpan.FromSeconds(1),
		stallInterval: TimeSpan.FromSeconds(2),
		stallTimeout: TimeSpan.FromSeconds(10),
		ct: cts.Token);

await consumer.StartAsync(queue, handler, cts.Token);
await schedulerTask;
```

## Exemplos (publisher + consumer em dois terminais)

Os exemplos já vêm prontos:
- `BullMQ.Net.ConsumerExample`
- `BullMQ.Net.PublisherExample`

Por padrão eles usam a queue do env `BULLMQ_TEST_QUEUE` (fallback: `BULLMQ_TEST_QUEUE`).

Terminal 1 (consumer):

```powershell
$env:BULLMQ_TEST_QUEUE="BULLMQ_TEST_QUEUE"; dotnet run -c Release --project .\BullMQ.Net.ConsumerExample\BullMQ.Net.ConsumerExample.csproj
```

Terminal 2 (publisher):

```powershell
$env:BULLMQ_TEST_QUEUE="BULLMQ_TEST_QUEUE"; dotnet run -c Release --project .\BullMQ.Net.PublisherExample\BullMQ.Net.PublisherExample.csproj
```

## Testes (Redis obrigatório)

Todos os testes são **integração real** (Redis é obrigatório e os testes falham se não houver Redis).

Suba um Redis local:

```bash
docker run -p 6379:6379 redis:7
```

Execute:

```bash
dotnet test -c Release
```

Convenção dos testes:
- Todos usam a mesma queue: `BULLMQ_TEST_QUEUE`.
- O harness faz uma limpeza mínima apenas de buffers (`wait`, `active`, `delayed`) para manter determinismo, **sem apagar** hashes/histórico de jobs.

## RepairTool (corrigir jobs “quebrados” para bull-board)

Se você tiver jobs antigos com JSON inválido em campos como `opts`/`data`/`stacktrace`/`returnvalue` (o que pode quebrar a UI), rode:

```powershell
dotnet run -c Release --project .\BullMQ.Net.RepairTool\BullMQ.Net.RepairTool.csproj -- --queue BULLMQ_TEST_QUEUE --mode idrange
```

Parâmetros úteis:
- `--queue <nome>`: queue alvo.
- `--mode sets|idrange`: `sets` inspeciona IDs encontrados em `wait/active/delayed/completed/failed`; `idrange` varre `1..bull:<queue>:id`.
- `--maxJobs <n>`: limita a quantidade inspecionada.
- `--fromId <n>` / `--toId <n>`: recorta o range no modo `idrange`.

O tool tenta **reparar sem apagar dados**. Se um jobId existir nas estruturas de estado mas o hash `bull:<queue>:<id>` estiver ausente, ele recria um hash mínimo (UI-safe).

## Versionamento (SemVer)

- `MAJOR`: quebra de compatibilidade
- `MINOR`: feature nova compatível
- `PATCH`: correção compatível

Tags Git:

```bash
git tag v0.2.0
git push origin v0.2.0
```

## Estrutura do repositório

- `BullMQ.Net/`: biblioteca principal
- `BullMQ.Net.Tests/`: 12 cenários de integração
- `BullMQ.Net.ConsumerExample/`: exemplo de consumer contínuo
- `BullMQ.Net.PublisherExample/`: exemplo de publisher (1 job por execução)
- `BullMQ.Net.RepairTool/`: utilitário de reparo de registros
