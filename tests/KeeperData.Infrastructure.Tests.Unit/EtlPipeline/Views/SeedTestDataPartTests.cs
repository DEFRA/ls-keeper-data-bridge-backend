using FluentAssertions;
using KeeperData.Core.EtlPipeline.Views;
using KeeperData.Core.EtlPipeline.Views.TestData;
using KeeperData.Infrastructure.EtlPipeline.Views;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace KeeperData.Infrastructure.Tests.Unit.EtlPipeline.Views;

/// <summary>The seeded keepers, run for real on top of the read model they are written into. The
/// fixture's 01/234/5678 is what a persona colliding with the extracts looks like.</summary>
public sealed class SeedTestDataPartTests : IDisposable
{
    private readonly string _workingDirectory =
        Directory.CreateTempSubdirectory("krds-seed-tests-").FullName;

    private readonly string _sourcePath;

    private static readonly DateTimeOffset QueryDate = new(2026, 9, 15, 7, 0, 3, TimeSpan.Zero);

    public SeedTestDataPartTests()
    {
        _sourcePath = Path.Combine(_workingDirectory, "staging.duckdb");
        SamExtractFixture.Create(_sourcePath);
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { Directory.Delete(_workingDirectory, recursive: true); } catch (IOException) { }
    }

    /// <summary>The acceptance criterion: the query a caller runs against the read model.</summary>
    [Fact]
    public async Task Finds_the_seeded_keeper_by_email_and_role()
    {
        var target = await SeedAsync(FullPersonas);

        Strings(target, """
            SELECT h.Cph
            FROM Holding h
            INNER JOIN PartyRole r ON r.HoldingId = h.Id
            INNER JOIN PartyContact c ON c.PartyId = r.PartyId
            WHERE c.Type = 'email' AND c.Value = 'defralivestock+single-holding@gmail.com' AND r.Role = 'holder'
            """)
            .Should().Equal(["03/202/0021"]);
    }

    [Fact]
    public async Task Writes_everything_the_persona_describes()
    {
        var target = await SeedAsync(FullPersonas);

        Strings(target, """
            SELECT p.PersonTitle || '|' || p.GivenName || '|' || p.FamilyName || '|' || p.Telephone || '|' ||
                   p.Mobile || '|' || p.AddressLine1 || '|' || p.AddressPostcode
            FROM Party p WHERE p.SourcePartyId = 'TEST-SINGLE-HOLDING'
            """)
            .Should().Equal(["MR|Joe|Bloggs|01632 960 890|07700 900123|1 Old Farm|LS1 1AA"]);

        Strings(target, """
            SELECT c.Type || '|' || c.Ordinal || '|' || c.Value
            FROM PartyContact c JOIN Party p ON p.Id = c.PartyId
            WHERE p.SourcePartyId = 'TEST-SINGLE-HOLDING'
            ORDER BY c.Type
            """)
            .Should().Equal(
                "email|1|defralivestock+single-holding@gmail.com",
                "mobile|1|07700 900123",
                "telephone|1|01632 960 890");

        Strings(target, """
            SELECT h.FeatureName || '|' || h.CphType || '|' || h.Town || '|' || h.OsMapReference || '|' || typeof(h.Easting)
            FROM Holding h WHERE h.Cph = '03/202/0021'
            """)
            .Should().Equal(["Old Farm|permanent|Leeds|TA6000060000|integer"]);

        Strings(target, """
            SELECT d.Herdmark || '|' || d.Cphh || '|' || d.AnimalSpeciesCode || '|' || d.AnimalPurposeCode
            FROM Herd d JOIN Holding h ON h.Id = d.HoldingId WHERE h.Cph = '03/202/0021'
            """)
            .Should().Equal(["930021|03/202/0021/01|CTT|CTT-BEEF-SCK"]);

        Strings(target, """
            SELECT a.AnimalSpeciesCode || '|' || a.AnimalProductionUsageCode || '|' || a.DiseaseType
            FROM HoldingAnimalProfile a JOIN Holding h ON h.Id = a.HoldingId WHERE h.Cph = '03/202/0021'
            """)
            .Should().Equal(["CTT|CTT-BEEF|TB"]);
    }

    /// <summary>A herd-level role is keyed on the herd's id, so a role whose id was derived any other
    /// way would still insert but would not be the row the read model would have written.</summary>
    [Fact]
    public async Task Resolves_every_reference_the_seeded_rows_make()
    {
        var target = await SeedAsync(FullPersonas);

        Strings(target, """
            SELECT r.Role || '|' || ifnull(d.Herdmark, '<holding>')
            FROM PartyRole r
            JOIN Party p ON p.Id = r.PartyId
            JOIN Holding h ON h.Id = r.HoldingId
            LEFT JOIN Herd d ON d.Id = r.HerdId
            WHERE p.SourcePartyId = 'TEST-SINGLE-HOLDING'
            ORDER BY r.Role
            """)
            .Should().Equal("holder|<holding>", "keeper|930021", "owner|930021");

        Scalar(target, """
            SELECT count(*) FROM PartyRole WHERE HerdId IS NOT NULL
              AND HerdId NOT IN (SELECT Id FROM Herd)
            """).Should().Be(0L);
    }

    [Fact]
    public async Task Takes_a_holding_the_extract_also_carries_away_from_it()
    {
        var target = await SeedAsync([Persona("TEST-COLLIDES", "01/234/5678", "AB1234")]);

        Strings(target, "SELECT FeatureName FROM Holding WHERE Cph='01/234/5678'")
            .Should().Equal(["Seeded Farm"], "the persona replaces the holding the extract supplied");

        Scalar(target, "SELECT count(*) FROM Holding WHERE Cph='01/234/5678'")
            .Should().Be(1L, "Cph is unique, so a seeded holding has to land on the row rather than beside it");

        Strings(target, """
            SELECT p.SourcePartyId || '|' || r.Role
            FROM PartyRole r
            JOIN Party p ON p.Id = r.PartyId
            JOIN Holding h ON h.Id = r.HoldingId
            WHERE h.Cph = '01/234/5678'
            ORDER BY 1
            """)
            .Should().Equal(["TEST-COLLIDES|holder"], "the real roles on a claimed holding are cleared");

        Scalar(target, """
            SELECT count(*) FROM Herd d JOIN Holding h ON h.Id = d.HoldingId WHERE h.Cph = '01/234/5678'
            """).Should().Be(0L, "the persona declares no herds, so the extract's must not survive");

        Scalar(target, """
            SELECT count(*) FROM HoldingAnimalProfile a JOIN Holding h ON h.Id = a.HoldingId
            WHERE h.Cph = '01/234/5678'
            """).Should().Be(0L);
    }

    [Fact]
    public async Task Leaves_the_holdings_no_persona_claims_alone()
    {
        var seeded = await SeedAsync([Persona("TEST-COLLIDES", "01/234/5678", "AB1234")]);
        var unseeded = await RunAsync("unseeded.sqlite", SqliteViewDefinition.Parts);

        const string claimed = "(SELECT Id FROM Holding WHERE Cph = '01/234/5678')";

        Strings(seeded, $"SELECT Cph FROM Holding WHERE Id NOT IN {claimed} ORDER BY Cph")
            .Should().Equal(Strings(unseeded, $"SELECT Cph FROM Holding WHERE Id NOT IN {claimed} ORDER BY Cph"));

        foreach (var table in new[] { "Herd", "HoldingAnimalProfile", "PartyRole" })
        {
            var sql = $"SELECT Id FROM {table} WHERE HoldingId NOT IN {claimed} ORDER BY Id";

            Strings(seeded, sql).Should().Equal(Strings(unseeded, sql),
                "{0} rows belonging to an unclaimed holding are left as the extract produced them", table);
        }
    }

    [Fact]
    public async Task Writes_a_value_carrying_a_quote_as_the_value_it_is()
    {
        var persona = Persona("TEST-QUOTED", "05/678/9012", "QU1234") with
        {
            Party = Persona("TEST-QUOTED", "05/678/9012", "QU1234").Party with { FamilyName = "O'Brien" }
        };

        var target = await SeedAsync([persona]);

        Strings(target, "SELECT FamilyName FROM Party WHERE SourcePartyId='TEST-QUOTED'")
            .Should().Equal(["O'Brien"]);
    }

    /// <summary>The counts are the export's reconciliation figures, so a table two parts wrote to has
    /// to be reported once, holding what it finally holds.</summary>
    [Fact]
    public async Task Counts_each_table_once_with_the_rows_it_ends_up_with()
    {
        var target = Path.Combine(_workingDirectory, "counted.sqlite");

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(
            _sourcePath, target, Parts(FullPersonas), QueryDate));

        result.Tables.Select(table => table.Name).Should().OnlyHaveUniqueItems();

        foreach (var table in result.Tables)
        {
            Scalar(target, $"SELECT count(*) FROM {table.Name}").Should().Be(
                table.RowCount, "{0}'s reported count must be what the database holds", table.Name);
        }

        result.Tables.Single(table => table.Name == "Party").RowCount
            .Should().Be(7, "the six parties the extract names, plus the seeded keeper");
    }

    [Fact]
    public async Task Identifies_a_seeded_transformation_as_a_different_one()
        => SqliteViewDefinition.VersionOf(Parts(FullPersonas))
            .Should().NotBe(SqliteViewDefinition.Version,
                "an export already built without the test data has to be rebuilt with it");

    /// <summary>The promise the additive policy makes to production: it adds a party and its roles
    /// and changes nothing else. Compared against the same extract exported without it.</summary>
    [Fact]
    public async Task Adds_to_a_holding_without_altering_anything_the_extract_supplied()
    {
        var seeded = await SeedAsync([AdditivePersona("CT35TP4RTY", "01/234/5678", "02/345/6789")]);
        var unseeded = await RunAsync("unseeded.sqlite", SqliteViewDefinition.Parts);

        foreach (var sql in new[]
        {
            "SELECT group_concat(Id, '|') FROM (SELECT Id FROM Holding ORDER BY Id)",
            "SELECT group_concat(Id, '|') FROM (SELECT Id FROM Herd ORDER BY Id)",
            "SELECT group_concat(Id, '|') FROM (SELECT Id FROM HoldingAnimalProfile ORDER BY Id)"
        })
        {
            Strings(seeded, sql).Should().Equal(Strings(unseeded, sql),
                "the additive policy writes to Party, PartyContact and PartyRole only");
        }

        const string existing = "SELECT group_concat(Id, '|') FROM (SELECT Id FROM PartyRole ORDER BY Id)";

        Strings(unseeded, existing).Single().Split('|')
            .Should().BeSubsetOf(Strings(seeded, existing).Single().Split('|'),
                "every role the extract produced survives; the persona's are added alongside");
    }

    [Fact]
    public async Task Finds_the_additive_keeper_on_every_cph_it_holds()
    {
        var target = await SeedAsync([AdditivePersona("CT35TP4RTY", "01/234/5678", "02/345/6789")]);

        Strings(target, """
            SELECT h.Cph
            FROM Holding h
            INNER JOIN PartyRole r ON r.HoldingId = h.Id
            INNER JOIN PartyContact c ON c.PartyId = r.PartyId
            WHERE c.Type = 'email' AND c.Value = 'ct35tp4rty@example.test' AND r.Role = 'holder'
            ORDER BY h.Cph
            """)
            .Should().Equal("01/234/5678", "02/345/6789");
    }

    [Fact]
    public async Task Costs_the_read_model_one_party_one_contact_and_one_role_per_holding()
    {
        var seeded = await SeedAsync([AdditivePersona("CT35TP4RTY", "01/234/5678", "02/345/6789")]);
        var unseeded = await RunAsync("unseeded-counts.sqlite", SqliteViewDefinition.Parts);

        foreach (var (table, growth) in new[]
        {
            ("Party", 1L), ("PartyContact", 1L), ("PartyRole", 2L), ("Holding", 0L), ("Herd", 0L), ("HoldingAnimalProfile", 0L)
        })
        {
            var sql = $"SELECT count(*) FROM {table}";

            Scalar(seeded, sql).Should().Be(Scalar(unseeded, sql) + growth,
                "{0} should grow by {1}", table, growth);
        }
    }

    /// <summary>A CPH the extract stopped carrying must cost the run nothing. 99/999/9999 is named by
    /// the fixture's holder extract but never reaches the holding population, which is exactly the
    /// shape of a retired CPH.</summary>
    [Fact]
    public async Task Stays_inert_where_the_holding_never_arrived()
    {
        var target = await SeedAsync([AdditivePersona("CT35TP4RTY", "99/999/9999", "02/345/6789")]);

        Scalar(target, "SELECT count(*) FROM Party WHERE SourcePartyId = 'CT35TP4RTY'")
            .Should().Be(1L, "the party still lands, so a seed that found nothing is diagnosable");

        Strings(target, """
            SELECT h.Cph FROM PartyRole r
            JOIN Party p ON p.Id = r.PartyId
            JOIN Holding h ON h.Id = r.HoldingId
            WHERE p.SourcePartyId = 'CT35TP4RTY'
            """)
            .Should().Equal(["02/345/6789"], "the holding that exists is attached, the one that does not is skipped");

        Scalar(target, "SELECT count(*) FROM PartyRole WHERE HoldingId NOT IN (SELECT Id FROM Holding)")
            .Should().Be(0L, "a role pointing at no holding is worse than no role");
    }

    [Fact]
    public async Task Writes_a_row_once_however_many_times_it_is_asked_for()
    {
        var persona = AdditivePersona("CT35TP4RTY", "01/234/5678");

        var target = await SeedAsync([persona, persona with { Name = "duplicate" }]);

        Scalar(target, "SELECT count(*) FROM Party WHERE SourcePartyId = 'CT35TP4RTY'").Should().Be(1L);
        Scalar(target, """
            SELECT count(*) FROM PartyContact c JOIN Party p ON p.Id = c.PartyId
            WHERE p.SourcePartyId = 'CT35TP4RTY'
            """).Should().Be(1L);
        Scalar(target, """
            SELECT count(*) FROM PartyRole r JOIN Party p ON p.Id = r.PartyId
            WHERE p.SourcePartyId = 'CT35TP4RTY'
            """).Should().Be(1L);
    }

    [Fact]
    public void Declares_only_the_tables_the_policy_writes()
    {
        SeedTestDataPart.Create(SeedTestData.For(TestDataPolicy.Additive)).TableNames
            .Should().Equal("Party", "PartyContact", "PartyRole");

        SeedTestDataPart.Create(FullPersonas).TableNames
            .Should().Contain(["Party", "PartyContact", "Holding", "Herd", "HoldingAnimalProfile", "PartyRole"]);
    }

    /// <summary>Test data must never take a run down, whatever is wrong with it.</summary>
    [Fact]
    public async Task Publishes_the_export_when_a_tolerated_part_fails()
    {
        var broken = new SqliteViewPart(
            "krds-test-data", "INSERT INTO target.NoSuchTable VALUES (1);", [], ["Party"],
            Required: false, ToleratesFailure: true);

        var target = await RunAsync("tolerated.sqlite", [.. SqliteViewDefinition.Parts, broken]);

        Scalar(target, "SELECT count(*) FROM Holding").Should().BeGreaterThan(0L,
            "the read model is published even though the seed could not run");
    }

    private static IReadOnlyList<TestPersona> FullPersonas => SeedTestData.For(TestDataPolicy.Full);

    /// <summary>A persona that attaches to holdings the extract owns, as the additive policy does.</summary>
    private static TestPersona AdditivePersona(string sourcePartyId, params string[] cphs) => new()
    {
        Name = sourcePartyId,
        Party = new TestParty
        {
            SourcePartyId = sourcePartyId,
            Email = $"{sourcePartyId.ToLowerInvariant()}@example.test",
            GivenName = "Test",
            FamilyName = "Holder"
        },
        Holdings =
        [
            .. cphs.Select(cph => new TestHolding { Cph = cph, Roles = [new TestPartyRole("holder")] })
        ]
    };

    private static TestPersona Persona(string sourcePartyId, string cph, string herdmark) => new()
    {
        Name = sourcePartyId,
        Party = new TestParty
        {
            SourcePartyId = sourcePartyId,
            Email = $"{sourcePartyId.ToLowerInvariant()}@example.test",
            GivenName = "Test",
            FamilyName = "Keeper"
        },
        Holdings =
        [
            new TestHolding
            {
                Cph = cph,
                Claimed = true,
                FeatureName = "Seeded Farm",
                Roles = [new TestPartyRole("holder")]
            }
        ]
    };

    private static IReadOnlyList<SqliteViewPart> Parts(IReadOnlyList<TestPersona> personas)
        => [.. SqliteViewDefinition.Parts, SeedTestDataPart.Create(personas)];

    private Task<string> SeedAsync(IReadOnlyList<TestPersona> personas)
        => RunAsync($"seeded-{Guid.NewGuid():N}.sqlite", Parts(personas));

    private async Task<string> RunAsync(string name, IReadOnlyList<SqliteViewPart> parts)
    {
        var target = Path.Combine(_workingDirectory, name);

        await Sut().WriteAsync(new SqliteViewWriteRequest(_sourcePath, target, parts, QueryDate));

        return target;
    }

    private static DuckDbSqliteViewWriter Sut() => new(
        Options.Create(new DuckDbConfiguration { SqliteExtensionPath = DuckDbSqliteExtension.Path }),
        NullLogger<DuckDbSqliteViewWriter>.Instance);

    private static long Scalar(string databasePath, string sql)
    {
        using var connection = Open(databasePath);
        using var command = connection.CreateCommand();
        command.CommandText = sql;

        return Convert.ToInt64(command.ExecuteScalar());
    }

    private static List<string> Strings(string databasePath, string sql)
    {
        using var connection = Open(databasePath);
        using var command = connection.CreateCommand();
        command.CommandText = sql;

        var values = new List<string>();
        using var reader = command.ExecuteReader();

        while (reader.Read())
        {
            values.Add(reader.GetString(0));
        }

        return values;
    }

    private static SqliteConnection Open(string databasePath)
    {
        var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadOnly");
        connection.Open();

        return connection;
    }
}
