using Gremlin.Net.Driver;
using Gremlin.Net.Driver.Exceptions;
using Gremlin.Net.Structure.IO.GraphSON;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using System.Text.Json;

namespace AzureCosmosDB.MCP.Toolkit.Services;

public class GremlinToolsService
{
    private readonly IConfiguration _configuration;
    private readonly ILogger<GremlinToolsService> _logger;
    private readonly string _gremlinEndpoint;
    private readonly string _primaryKey;

    public GremlinToolsService(IConfiguration configuration, ILogger<GremlinToolsService> logger)
    {
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        // Derive Gremlin endpoint from COSMOS_ENDPOINT
        var cosmosEndpoint = Environment.GetEnvironmentVariable("COSMOS_ENDPOINT") ?? "";
        _gremlinEndpoint = DeriveGremlinEndpoint(cosmosEndpoint);
        
        _primaryKey = Environment.GetEnvironmentVariable("COSMOS_PRIMARY_KEY") ?? "";
        
        if (string.IsNullOrEmpty(_primaryKey))
        {
            _logger.LogWarning("COSMOS_PRIMARY_KEY is not set. Gremlin operations will fail.");
        }
    }

    private string DeriveGremlinEndpoint(string cosmosEndpoint)
    {
        // Convert: https://account.documents.azure.com:443/
        // To: account.gremlin.cosmos.azure.com
        try
        {
            var uri = new Uri(cosmosEndpoint);
            var host = uri.Host; // account.documents.azure.com
            var accountName = host.Split('.')[0];
            return $"{accountName}.gremlin.cosmos.azure.com";
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to derive Gremlin endpoint from COSMOS_ENDPOINT: {Endpoint}", cosmosEndpoint);
            return "";
        }
    }

    private GremlinClient CreateGremlinClient(string databaseId, string graphId)
    {
        if (string.IsNullOrEmpty(_gremlinEndpoint))
        {
            throw new InvalidOperationException("Gremlin endpoint could not be derived. Check COSMOS_ENDPOINT environment variable.");
        }

        if (string.IsNullOrEmpty(_primaryKey))
        {
            throw new InvalidOperationException("COSMOS_PRIMARY_KEY environment variable is required for Gremlin operations.");
        }

        var containerLink = $"/dbs/{databaseId}/colls/{graphId}";
        var gremlinServer = new GremlinServer(
            hostname: _gremlinEndpoint,
            port: 443,
            enableSsl: true,
            username: containerLink,
            password: _primaryKey
        );

        var connectionPoolSettings = new ConnectionPoolSettings
        {
            MaxInProcessPerConnection = 32,
            PoolSize = 4,
            ReconnectionAttempts = 3,
            ReconnectionBaseDelay = TimeSpan.FromSeconds(1)
        };

        return new GremlinClient(
            gremlinServer,
            new GraphSON2MessageSerializer(),
            connectionPoolSettings
        );
    }

    private void ValidateRequiredParameter(string value, string paramName)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ArgumentException($"Parameter '{paramName}' is required.", paramName);
        }
    }

    /// <summary>
    /// Adds a vertex to the graph with the specified label and properties.
    /// </summary>
    public async Task<string> AddVertex(string databaseId, string graphId, string label, string vertexId, JsonElement? properties, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(label, nameof(label));
            ValidateRequiredParameter(vertexId, nameof(vertexId));

            _logger.LogInformation("Adding vertex '{VertexId}' with label '{Label}' to {DatabaseId}/{GraphId}",
                vertexId, label, databaseId, graphId);

            // Build Gremlin query
            var query = $"g.addV('{EscapeGremlin(label)}').property('id', '{EscapeGremlin(vertexId)}').property('pk', '{EscapeGremlin(vertexId)}')";
            
            // Add additional properties if provided
            if (properties.HasValue && properties.Value.ValueKind == JsonValueKind.Object)
            {
                foreach (var prop in properties.Value.EnumerateObject())
                {
                    var propName = EscapeGremlin(prop.Name);
                    var propValue = GetGremlinPropertyValue(prop.Value);
                    query += $".property('{propName}', {propValue})";
                }
            }

            using var client = CreateGremlinClient(databaseId, graphId);
            await client.SubmitAsync<dynamic>(query);

            _logger.LogInformation("Successfully added vertex '{VertexId}'", vertexId);

            return JsonConvert.SerializeObject(new
            {
                success = true,
                vertexId = vertexId,
                label = label,
                message = $"Vertex '{vertexId}' created successfully"
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin error adding vertex: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error adding vertex");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }

    /// <summary>
    /// Adds an edge between two vertices with the specified label and properties.
    /// </summary>
    public async Task<string> AddEdge(string databaseId, string graphId, string label, string fromVertexId, string toVertexId, JsonElement? properties, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(label, nameof(label));
            ValidateRequiredParameter(fromVertexId, nameof(fromVertexId));
            ValidateRequiredParameter(toVertexId, nameof(toVertexId));

            _logger.LogInformation("Adding edge '{Label}' from '{FromId}' to '{ToId}' in {DatabaseId}/{GraphId}",
                label, fromVertexId, toVertexId, databaseId, graphId);

            // Build Gremlin query - use partition key for vertex lookup
            var query = $"g.V(['{EscapeGremlin(fromVertexId)}', '{EscapeGremlin(fromVertexId)}']).addE('{EscapeGremlin(label)}').to(g.V(['{EscapeGremlin(toVertexId)}', '{EscapeGremlin(toVertexId)}']))";
            
            // Add additional properties if provided
            if (properties.HasValue && properties.Value.ValueKind == JsonValueKind.Object)
            {
                foreach (var prop in properties.Value.EnumerateObject())
                {
                    var propName = EscapeGremlin(prop.Name);
                    var propValue = GetGremlinPropertyValue(prop.Value);
                    query += $".property('{propName}', {propValue})";
                }
            }

            using var client = CreateGremlinClient(databaseId, graphId);
            await client.SubmitAsync<dynamic>(query);

            _logger.LogInformation("Successfully added edge '{Label}' from '{FromId}' to '{ToId}'", label, fromVertexId, toVertexId);

            return JsonConvert.SerializeObject(new
            {
                success = true,
                label = label,
                fromVertexId = fromVertexId,
                toVertexId = toVertexId,
                message = $"Edge '{label}' created from '{fromVertexId}' to '{toVertexId}'"
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin error adding edge: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error adding edge");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }

    /// <summary>
    /// Drops (deletes) a vertex by its ID.
    /// </summary>
    public async Task<string> DropVertex(string databaseId, string graphId, string vertexId, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(vertexId, nameof(vertexId));

            _logger.LogInformation("Dropping vertex '{VertexId}' from {DatabaseId}/{GraphId}",
                vertexId, databaseId, graphId);

            // Use partition key for vertex lookup
            var query = $"g.V(['{EscapeGremlin(vertexId)}', '{EscapeGremlin(vertexId)}']).drop()";

            using var client = CreateGremlinClient(databaseId, graphId);
            await client.SubmitAsync<dynamic>(query);

            _logger.LogInformation("Successfully dropped vertex '{VertexId}'", vertexId);

            return JsonConvert.SerializeObject(new
            {
                success = true,
                vertexId = vertexId,
                message = $"Vertex '{vertexId}' deleted successfully"
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin error dropping vertex: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error dropping vertex");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }

    /// <summary>
    /// Drops (deletes) an edge by its ID.
    /// </summary>
    public async Task<string> DropEdge(string databaseId, string graphId, string edgeId, string partitionKey, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(edgeId, nameof(edgeId));
            ValidateRequiredParameter(partitionKey, nameof(partitionKey));

            _logger.LogInformation("Dropping edge '{EdgeId}' from {DatabaseId}/{GraphId}",
                edgeId, databaseId, graphId);

            // Edge lookup requires partition key of source vertex
            var query = $"g.E(['{EscapeGremlin(edgeId)}', '{EscapeGremlin(partitionKey)}']).drop()";

            using var client = CreateGremlinClient(databaseId, graphId);
            await client.SubmitAsync<dynamic>(query);

            _logger.LogInformation("Successfully dropped edge '{EdgeId}'", edgeId);

            return JsonConvert.SerializeObject(new
            {
                success = true,
                edgeId = edgeId,
                message = $"Edge '{edgeId}' deleted successfully"
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin error dropping edge: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error dropping edge");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }

    private static string EscapeGremlin(string value)
    {
        // Escape single quotes and backslashes for Gremlin string literals
        return value.Replace("\\", "\\\\").Replace("'", "\\'");
    }

    private static string GetGremlinPropertyValue(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.String => $"'{EscapeGremlin(element.GetString() ?? "")}'",
            JsonValueKind.Number => element.GetRawText(),
            JsonValueKind.True => "true",
            JsonValueKind.False => "false",
            _ => $"'{EscapeGremlin(element.GetRawText())}'"
        };
    }

    /// <summary>
    /// Executes an arbitrary Gremlin query for graph traversal.
    /// </summary>
    public async Task<string> ExecuteGremlinQuery(string databaseId, string graphId, string query, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(query, nameof(query));

            _logger.LogInformation("Executing Gremlin query on {DatabaseId}/{GraphId}: {Query}",
                databaseId, graphId, query);

            using var client = CreateGremlinClient(databaseId, graphId);
            var resultSet = await client.SubmitAsync<dynamic>(query);
            var rawResults = resultSet.ToList();

            _logger.LogInformation("Gremlin query returned {Count} results", rawResults.Count);

            // Convert each dynamic result to a JToken for proper JSON serialization.
            // Results may be strings, numbers, dictionaries, or lists depending on the query.
            var parsedResults = rawResults.Select(r =>
            {
                try
                {
                    if (r is string s) return JToken.Parse(s);
                    return JToken.FromObject(r);
                }
                catch { return r != null ? new JValue(r.ToString()) : JValue.CreateNull(); }
            }).ToList();

            return JsonConvert.SerializeObject(new
            {
                success = true,
                count = parsedResults.Count,
                results = parsedResults
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin query error: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error executing Gremlin query");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }

    /// <summary>
    /// Updates properties on an existing vertex.
    /// </summary>
    public async Task<string> UpdateVertex(string databaseId, string graphId, string vertexId, JsonElement properties, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(vertexId, nameof(vertexId));

            if (properties.ValueKind != JsonValueKind.Object)
            {
                throw new ArgumentException("Properties must be a JSON object", nameof(properties));
            }

            _logger.LogInformation("Updating vertex '{VertexId}' in {DatabaseId}/{GraphId}",
                vertexId, databaseId, graphId);

            // Build Gremlin query to update properties
            var query = $"g.V(['{EscapeGremlin(vertexId)}', '{EscapeGremlin(vertexId)}'])";
            
            foreach (var prop in properties.EnumerateObject())
            {
                var propName = EscapeGremlin(prop.Name);
                var propValue = GetGremlinPropertyValue(prop.Value);
                query += $".property('{propName}', {propValue})";
            }

            using var client = CreateGremlinClient(databaseId, graphId);
            var resultSet = await client.SubmitAsync<dynamic>(query);
            var results = resultSet.ToList();

            if (results.Count == 0)
            {
                return JsonConvert.SerializeObject(new { error = $"Vertex '{vertexId}' not found" });
            }

            _logger.LogInformation("Successfully updated vertex '{VertexId}'", vertexId);

            return JsonConvert.SerializeObject(new
            {
                success = true,
                vertexId = vertexId,
                message = $"Vertex '{vertexId}' updated successfully"
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin error updating vertex: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error updating vertex");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }

    /// <summary>
    /// Updates properties on an existing edge.
    /// </summary>
    public async Task<string> UpdateEdge(string databaseId, string graphId, string edgeId, string partitionKey, JsonElement properties, CancellationToken cancellationToken = default)
    {
        try
        {
            ValidateRequiredParameter(databaseId, nameof(databaseId));
            ValidateRequiredParameter(graphId, nameof(graphId));
            ValidateRequiredParameter(edgeId, nameof(edgeId));
            ValidateRequiredParameter(partitionKey, nameof(partitionKey));

            if (properties.ValueKind != JsonValueKind.Object)
            {
                throw new ArgumentException("Properties must be a JSON object", nameof(properties));
            }

            _logger.LogInformation("Updating edge '{EdgeId}' in {DatabaseId}/{GraphId}",
                edgeId, databaseId, graphId);

            // Build Gremlin query to update edge properties
            var query = $"g.E(['{EscapeGremlin(edgeId)}', '{EscapeGremlin(partitionKey)}'])";
            
            foreach (var prop in properties.EnumerateObject())
            {
                var propName = EscapeGremlin(prop.Name);
                var propValue = GetGremlinPropertyValue(prop.Value);
                query += $".property('{propName}', {propValue})";
            }

            using var client = CreateGremlinClient(databaseId, graphId);
            var resultSet = await client.SubmitAsync<dynamic>(query);
            var results = resultSet.ToList();

            if (results.Count == 0)
            {
                return JsonConvert.SerializeObject(new { error = $"Edge '{edgeId}' not found" });
            }

            _logger.LogInformation("Successfully updated edge '{EdgeId}'", edgeId);

            return JsonConvert.SerializeObject(new
            {
                success = true,
                edgeId = edgeId,
                message = $"Edge '{edgeId}' updated successfully"
            });
        }
        catch (ArgumentException ex)
        {
            _logger.LogWarning(ex, "Invalid parameter: {Message}", ex.Message);
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
        catch (ResponseException rex)
        {
            _logger.LogError(rex, "Gremlin error updating edge: {StatusCode}", rex.StatusCode);
            return JsonConvert.SerializeObject(new { error = rex.Message, statusCode = (int)rex.StatusCode });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error updating edge");
            return JsonConvert.SerializeObject(new { error = ex.Message });
        }
    }
}
