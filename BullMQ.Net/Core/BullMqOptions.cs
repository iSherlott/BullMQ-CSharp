using System;

namespace BullMQ.Net.Core;

public sealed class BullMqOptions
{
    public RedisOptions Redis { get; set; } = new();
    public DefaultJobOptions DefaultOptions { get; set; } = new();

    public sealed class RedisOptions
    {
        public string Host { get; set; } = "localhost";
        public int Port { get; set; } = 6379;
        public int Db { get; set; } = 0;
        public string Password { get; set; } = "";
        public bool Ssl { get; set; } = false;
        public string KeyPrefix { get; set; } = "bull";

        public string ConnectionString
        {
            get
            {
                var passwordPart = string.IsNullOrWhiteSpace(Password) ? "" : $",password={Password}";
                var sslPart = Ssl ? ",ssl=True" : "";
                return $"{Host}:{Port},defaultDatabase={Db}{passwordPart}{sslPart},abortConnect=false";
            }
        }
    }

    public sealed class DefaultJobOptions
    {
        public int Attempts { get; set; } = 3;
        public bool RemoveOnComplete { get; set; } = false;
        public bool RemoveOnFail { get; set; } = false;
        public int Delay { get; set; } = 0; // ms
    }
}
