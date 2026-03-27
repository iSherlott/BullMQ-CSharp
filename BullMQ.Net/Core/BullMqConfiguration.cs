using System;
using System.IO;
using Microsoft.Extensions.Configuration;

namespace BullMQ.Net.Core;

public static class BullMqConfiguration
{
    public static BullMqOptions LoadFromAppSettings(string? basePath = null, string fileName = "appsettings.json")
    {
        var builder = new ConfigurationBuilder();

        if (!string.IsNullOrWhiteSpace(basePath))
        {
            builder.SetBasePath(basePath);
        }
        else
        {
            var appBase = AppContext.BaseDirectory;
            var appBaseConfigPath = Path.Combine(appBase, fileName);
            builder.SetBasePath(File.Exists(appBaseConfigPath) ? appBase : Directory.GetCurrentDirectory());
        }

        builder.AddJsonFile(fileName, optional: false, reloadOnChange: false);
        builder.AddJsonFile("appsettings.local.json", optional: true, reloadOnChange: false);

        var config = builder.Build();
        var opts = new BullMqOptions();
        config.GetSection("BullMQ").Bind(opts);
        return opts;
    }
}
