using System.Security.Cryptography;
using DuckDB.NET.Data;
using FluentAssertions;
using KeeperData.Core.EtlPipeline.Views;
using KeeperData.Infrastructure.EtlPipeline.Views;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace KeeperData.Infrastructure.Tests.Unit.EtlPipeline.Views;

/// <summary>The transformation itself, run for real against a DuckDB source and read back out of the
/// SQLite it produces. These are the acceptance criteria the read model has to keep meeting.</summary>
public sealed class DuckDbSqliteViewWriterTests : IDisposable
{
    private readonly string _workingDirectory =
        Directory.CreateTempSubdirectory("krds-view-tests-").FullName;

    private readonly string _sourcePath;

    /// <summary>The as-at date every run in this class is evaluated for. The CTS fixture's dates sit
    /// either side of it, so a transformation that ignored it would fail visibly rather than by
    /// drifting on whatever day the suite happens to run.</summary>
    private static readonly DateTimeOffset QueryDate =
        new(2026, 9, 15, 7, 0, 3, TimeSpan.Zero);

    public DuckDbSqliteViewWriterTests()
    {
        _sourcePath = Path.Combine(_workingDirectory, "staging.duckdb");
        SamExtractFixture.Create(_sourcePath);
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { Directory.Delete(_workingDirectory, recursive: true); } catch (IOException) { }
    }

    private static DuckDbSqliteViewWriter Sut(string? memoryLimit = null) => new(
        Options.Create(new DuckDbConfiguration
        {
            SqliteExtensionPath = DuckDbSqliteExtension.Path,
            MemoryLimit = memoryLimit
        }),
        NullLogger<DuckDbSqliteViewWriter>.Instance);

    private async Task<string> RunAsync(string name = "krds-db.sqlite")
    {
        var target = Path.Combine(_workingDirectory, name);

        await Sut().WriteAsync(
            new SqliteViewWriteRequest(_sourcePath, target, SqliteViewDefinition.Parts, QueryDate));

        return target;
    }

    [Fact]
    public async Task Produces_every_table_the_read_model_declares()
    {
        var target = await RunAsync();

        foreach (var table in SqliteViewDefinition.TableNames)
        {
            Scalar(target, $"SELECT count(*) FROM sqlite_master WHERE type='table' AND name='{table}'")
                .Should().Be(1L, "{0} is part of the read model", table);
        }
    }

    /// <summary>The remote environments that load no CTS extracts. Before the parts were gated the
    /// whole script failed to bind here, and the SAM read model was lost along with the CTS one.</summary>
    [Fact]
    public async Task Skips_the_cts_projection_when_the_staging_database_holds_no_cts_tables()
    {
        var source = Path.Combine(_workingDirectory, "sam-only.duckdb");
        SamExtractFixture.Create(source, includeCts: false);

        var target = Path.Combine(_workingDirectory, "sam-only.sqlite");

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(
            source, target, SqliteViewDefinition.Parts, QueryDate));

        result.Tables.Select(table => table.Name).Should().Equal(
            "Party", "PartyContact", "Holding", "Herd", "HoldingAnimalProfile", "PartyRole");

        Scalar(target, "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='CtsOpenLocation'")
            .Should().Be(0L, "an absent table tells a reader CTS was never loaded; an empty one would not");

        Scalar(target, "SELECT count(*) FROM Holding").Should().Be(4L, "the SAM half is unaffected");
    }

    /// <summary>All of a part's tables or none of them: a projection run over half its sources would
    /// answer confidently and wrongly.</summary>
    [Fact]
    public async Task Skips_the_cts_projection_when_only_some_of_its_tables_were_loaded()
    {
        var source = Path.Combine(_workingDirectory, "partial-cts.duckdb");
        SamExtractFixture.Create(source);
        Drop(source, "cts_counties");

        var target = Path.Combine(_workingDirectory, "partial-cts.sqlite");

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(
            source, target, SqliteViewDefinition.Parts, QueryDate));

        result.Tables.Select(table => table.Name).Should().NotContain("CtsOpenLocation");
    }

    [Fact]
    public async Task Refuses_to_build_a_read_model_with_no_sam_tables_to_build_it_from()
    {
        var source = Path.Combine(_workingDirectory, "cts-only.duckdb");
        CtsExtractFixture.Create(source);

        var act = async () => await Sut().WriteAsync(new SqliteViewWriteRequest(
            source, Path.Combine(_workingDirectory, "never-written.sqlite"),
            SqliteViewDefinition.Parts, QueryDate));

        (await act.Should().ThrowAsync<InvalidOperationException>())
            .Which.Message.Should().Contain("sam_party").And.Contain("krds-read-model",
                "a required part names what it was missing rather than leaving a binder error to explain it");
    }

    /// <summary>What keeps the declared lists honest. A script that starts reading a new staging
    /// table gets it from a fixture, and this fails until it is declared alongside.</summary>
    [Fact]
    public void Declares_every_staging_table_its_parts_read()
    {
        var samOnly = Path.Combine(_workingDirectory, "declared-sam.duckdb");
        SamExtractFixture.Create(samOnly, includeCts: false);

        var ctsOnly = Path.Combine(_workingDirectory, "declared-cts.duckdb");
        CtsExtractFixture.Create(ctsOnly);

        StagedTables(samOnly).Should().BeEquivalentTo(Part("krds-read-model").RequiredSourceTables);
        StagedTables(ctsOnly).Should().BeEquivalentTo(Part("cts-open-locations").RequiredSourceTables);
    }

    private static SqliteViewPart Part(string name)
        => SqliteViewDefinition.Parts.Single(part => part.Name == name);

    private static void Drop(string databasePath, string table)
    {
        using var connection = new DuckDBConnection($"Data Source={databasePath}");
        connection.Open();

        using var command = connection.CreateCommand();
        command.CommandText = $"DROP TABLE {table}";
        command.ExecuteNonQuery();
    }

    private static List<string> StagedTables(string databasePath)
    {
        using var connection = new DuckDBConnection($"Data Source={databasePath}");
        connection.Open();

        using var command = connection.CreateCommand();
        command.CommandText = "SELECT table_name FROM duckdb_tables()";

        var tables = new List<string>();
        using var reader = command.ExecuteReader();

        while (reader.Read())
        {
            tables.Add(reader.GetString(0));
        }

        return tables;
    }

    [Fact]
    public async Task Applies_the_configured_memory_limit()
    {
        var target = Path.Combine(_workingDirectory, "memory-limited.sqlite");

        var result = await Sut("512MB").WriteAsync(new SqliteViewWriteRequest(
            _sourcePath, target, SqliteViewDefinition.Parts, QueryDate));

        result.Tables.Should().HaveCount(SqliteViewDefinition.TableNames.Count);
    }

    [Fact]
    public async Task Disables_insertion_order_preservation()
    {
        var target = Path.Combine(_workingDirectory, "settings.sqlite");
        const string sql = """
            CREATE TABLE target.WriterSettings (PreserveInsertionOrder BOOLEAN);
            INSERT INTO target.WriterSettings
            SELECT current_setting('preserve_insertion_order');
            """;

        await Sut().WriteAsync(new SqliteViewWriteRequest(
            _sourcePath, target, [new SqliteViewPart("settings", sql, [], ["WriterSettings"], Required: true)], QueryDate));

        Scalar(target, "SELECT PreserveInsertionOrder FROM WriterSettings").Should().Be(0);
    }

    [Fact]
    public async Task Counts_the_rows_it_wrote_into_each_table()
    {
        var target = Path.Combine(_workingDirectory, "counted.sqlite");

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(
            _sourcePath, target, SqliteViewDefinition.Parts, QueryDate));

        result.Tables.Should().BeEquivalentTo(new[]
        {
            new SqliteViewTable("Party", 6),
            new SqliteViewTable("PartyContact", 13),
            new SqliteViewTable("Holding", 4),
            new SqliteViewTable("Herd", 1),
            new SqliteViewTable("HoldingAnimalProfile", 2),
            new SqliteViewTable("PartyRole", 5),
            new SqliteViewTable("CtsOpenLocation", 9)
        });
    }

    [Fact]
    public async Task Builds_the_party_population_from_every_source_that_names_one()
    {
        var target = await RunAsync();

        // P1/P2/P3/P6 are named directly, P4 only holds CPHs, P5 only appears as a herd keeper token.
        Strings(target, "SELECT SourcePartyId FROM Party ORDER BY SourcePartyId")
            .Should().Equal("P1", "P2", "P3", "P4", "P5", "P6");
    }

    [Fact]
    public async Task Stores_missing_value_sentinels_as_nulls()
    {
        var target = await RunAsync();

        // P6 appears in no other extract, so '-', ',', '' and whitespace have nothing to give way to.
        Strings(target, "SELECT ifnull(PersonTitle,'<null>') || '|' || ifnull(GivenName,'<null>') || '|' || " +
                        "ifnull(FamilyName,'<null>') || '|' || ifnull(Telephone,'<null>') || '|' || " +
                        "ifnull(Email,'<null>') || '|' || ifnull(Roles,'<null>') " +
                        "FROM Party WHERE SourcePartyId='P6'")
            .Should().Equal(["<null>|<null>|<null>|<null>|<null>|<null>"]);

        // The same sentinels appear across P6's address columns and must normalise away identically.
        Strings(target, "SELECT ifnull(AddressLine1,'<null>') || '|' || ifnull(AddressStreet,'<null>') || '|' || " +
                        "ifnull(AddressTown,'<null>') || '|' || ifnull(AddressLocality,'<null>') || '|' || " +
                        "ifnull(AddressNation,'<null>') || '|' || ifnull(AddressPostcode,'<null>') || '|' || " +
                        "ifnull(AddressCountryCode,'<null>') " +
                        "FROM Party WHERE SourcePartyId='P6'")
            .Should().Equal(["<null>|<null>|<null>|<null>|<null>|<null>|<null>"]);

        Scalar(target, "SELECT count(*) FROM PartyContact c JOIN Party p ON p.Id = c.PartyId " +
                       "WHERE p.SourcePartyId='P6'")
            .Should().Be(0L, "a sentinel is no contact at all, not a contact with an empty value");
    }

    [Fact]
    public async Task Never_lets_a_sentinel_beat_a_real_value_from_the_other_extract()
    {
        var target = await RunAsync();

        // P4 is absent from sam_party entirely, so the holder extract is the only source of a name.
        Strings(target, "SELECT GivenName FROM Party WHERE SourcePartyId='P4'").Should().Equal(["Derek"]);

        // P2's names are sentinels in sam_party. A sentinel means absent, so the holder's real names
        // must win rather than being masked and normalised away to null.
        Strings(target, "SELECT GivenName || '|' || FamilyName FROM Party WHERE SourcePartyId='P2'")
            .Should().Equal(["Brenda|Baker"]);
    }

    /// <summary>Contact details follow the same rule as names: sam_cph_holder carries a title,
    /// telephone, mobile and email of its own, and a sentinel in sam_party must not mask any of
    /// them.</summary>
    [Fact]
    public async Task Falls_back_to_the_holder_for_contact_details_sam_party_only_sentinels()
    {
        var target = await RunAsync();

        // Every one of P2's four contact columns is '-', ',', '' or absent in sam_party.
        Strings(target, "SELECT PersonTitle || '|' || Telephone || '|' || Mobile || '|' || Email " +
                        "FROM Party WHERE SourcePartyId='P2'")
            .Should().Equal(["Mrs|01392 000002|07700 900002|brenda.baker@example.test"],
                "a sentinel means absent, and the holder-sourced email is folded like any other");
    }

    /// <summary>The production majority: most parties are named by sam_cph_holder and by nothing
    /// else, so taking contact details from sam_party alone would discard them.</summary>
    [Fact]
    public async Task Takes_contact_details_from_the_holder_when_sam_party_never_names_the_party()
    {
        var target = await RunAsync();

        Strings(target, "SELECT PersonTitle || '|' || ifnull(Telephone,'<null>') || '|' || Mobile || '|' || Email " +
                        "FROM Party WHERE SourcePartyId='P4'")
            .Should().Equal(["Mr|<null>|07700 900004|derek.dunn@example.test"]);
    }

    [Fact]
    public async Task Keeps_sam_party_as_the_authority_when_both_extracts_carry_a_real_value()
    {
        var target = await RunAsync();

        // P3 is 'Ms' in sam_party and 'Dr' in sam_cph_holder. The fallback fills gaps; it does not
        // reorder precedence.
        Strings(target, "SELECT PersonTitle FROM Party WHERE SourcePartyId='P3'")
            .Should().Equal(["Ms"]);
    }

    /// <summary>Address follows the same precedence rule as every other contact attribute: sam_party
    /// is authoritative when it carries a real value, and sam_cph_holder only fills gaps.</summary>
    [Fact]
    public async Task Maps_address_from_sam_party_when_present()
    {
        var target = await RunAsync();

        // P1's address lives in sam_party alone.
        Strings(target, "SELECT AddressLine1 || '|' || AddressStreet || '|' || AddressTown || '|' || AddressLocality || '|' || " +
                        "AddressNation || '|' || AddressPostcode || '|' || AddressCountryCode " +
                        "FROM Party WHERE SourcePartyId='P1'")
            .Should().Equal(["Archer Farm|Mill Lane|Exeter|Exeter District|England|EX1 2AA|GB"]);

        // P3 has a real address in sam_party, which a different one in sam_cph_holder must not
        // displace - the same precedence as its PersonTitle.
        Strings(target, "SELECT AddressLine1 FROM Party WHERE SourcePartyId='P3'")
            .Should().Equal(["Cooper House"]);
    }

    /// <summary>P2's address is a sentinel in sam_party, so the holder's real address must come
    /// through rather than being masked and normalised away to null.</summary>
    [Fact]
    public async Task Falls_back_to_the_holder_for_address_details_sam_party_only_sentinels()
    {
        var target = await RunAsync();

        Strings(target, "SELECT AddressLine1 || '|' || AddressStreet || '|' || ifnull(AddressTown,'<null>') || '|' || " +
                        "ifnull(AddressLocality,'<null>') || '|' || AddressNation || '|' || AddressPostcode || '|' || AddressCountryCode " +
                        "FROM Party WHERE SourcePartyId='P2'")
            .Should().Equal(["Baker Cottage|Fore Street|Exeter|<null>|England|EX1 3BB|GB"]);
    }

    /// <summary>P4 is named by sam_cph_holder alone, so its address - like its contact details -
    /// comes entirely from the holder extract.</summary>
    [Fact]
    public async Task Takes_address_from_the_holder_when_sam_party_never_names_the_party()
    {
        var target = await RunAsync();

        Strings(target, "SELECT AddressLine1 || '|' || ifnull(AddressStreet,'<null>') || '|' || AddressTown || '|' || " +
                        "AddressLocality || '|' || AddressNation || '|' || AddressPostcode || '|' || ifnull(AddressCountryCode,'<null>') " +
                        "FROM Party WHERE SourcePartyId='P4'")
            .Should().Equal(["Dunn Farm|<null>|Newport|Newport District|Wales|NP1 2CC|<null>"]);
    }

    [Fact]
    public async Task Creates_holdings_only_from_the_canonical_extract()
    {
        var target = await RunAsync();

        Strings(target, "SELECT Cph FROM Holding ORDER BY Cph")
            .Should().Equal("01/234/5678", "02/345/6789", "03/456/7890", "04/567/8901");
    }

    [Fact]
    public async Task Keeps_attributes_when_the_canonical_cph_needed_trimming()
    {
        var target = await RunAsync();

        Strings(target, "SELECT FeatureName || '|' || Town FROM Holding WHERE Cph='03/456/7890'")
            .Should().Equal(["Spaced Farm|Bodmin"]);
    }

    [Fact]
    public async Task Takes_holding_attributes_from_the_most_recent_source_record()
    {
        var target = await RunAsync();

        // Both records are current, so the date is a deterministic tie-break rather than a currency
        // rule - but the address must still follow the record the name came from.
        Strings(target, "SELECT FeatureName || '|' || Street FROM Holding WHERE Cph='01/234/5678'")
            .Should().Equal(["Main Farm|New Street"]);
    }

    [Fact]
    public async Task Stores_the_numeric_address_fields_as_integers()
    {
        var target = await RunAsync();

        // The most recent record supplies the numbers, and they land as SQLite integers even
        // though the staging column is VARCHAR - the target type is declared, not inherited.
        Strings(target, "SELECT Udprn || '|' || Easting || '|' || Northing || '|' || typeof(Udprn) " +
                        "FROM Holding WHERE Cph='01/234/5678'")
            .Should().Equal(["80000002|300002|400002|integer"]);

        // The later '02/345/6789' record carries no numbers, so the earlier real ones win.
        Strings(target, "SELECT Udprn FROM Holding WHERE Cph='02/345/6789'")
            .Should().Equal(["80000003"]);
    }

    [Fact]
    public async Task The_address_numbers_follow_the_same_record_the_name_came_from()
    {
        var target = await RunAsync();

        // The ordering date ties for 04/567/8901; whichever record wins, its numbers come with it.
        Strings(target, "SELECT FeatureName || '|' || Udprn FROM Holding WHERE Cph='04/567/8901'")
            .Should().ContainSingle()
            .Which.Should().BeOneOf("Tied Alpha|80000006", "Tied Beta|80000007");
    }

    [Fact]
    public async Task Falls_back_to_an_earlier_record_when_the_latest_name_is_a_placeholder()
    {
        var target = await RunAsync();

        Strings(target, "SELECT FeatureName FROM Holding WHERE Cph='02/345/6789'")
            .Should().Equal(["Known Farm"], "'Notknown' stands for absence, so it must not win");
    }

    [Fact]
    public async Task Normalises_the_organisation_name_placeholder_to_null()
    {
        var target = await RunAsync();

        Scalar(target, "SELECT count(*) FROM Party WHERE OrganisationName IS NOT NULL")
            .Should().Be(0L, "'No Organisation Name' must not read as an organisation");
    }

    [Fact]
    public async Task Stores_email_folded_so_it_can_be_found_whatever_case_it_was_supplied_in()
    {
        var target = await RunAsync();

        Strings(target, "SELECT Email FROM Party WHERE SourcePartyId='P1'")
            .Should().Equal(["alan.archer@example.test"], "the source capitalises email inconsistently");

        // The point of folding: an equality match finds the row, which is what keeps the index
        // usable. Matching COLLATE NOCASE instead would work but could not use it.
        Strings(target, "SELECT p.SourcePartyId FROM PartyContact c JOIN Party p ON p.Id = c.PartyId " +
                        "WHERE c.Type = 'email' AND c.Value = 'alan.archer@example.test'")
            .Should().Equal(["P1"]);

        QueryPlan(target, "SELECT PartyId FROM PartyContact WHERE Type = 'email' AND Value = 'alan.archer@example.test'")
            .Should().Contain("ix_party_contact_type_value");
    }

    /// <summary>The API reads a page of holdings' contacts by party, which only the primary key's own
    /// index serves: without it, every page would scan the whole table.</summary>
    [Fact]
    public async Task Serves_a_partys_contacts_through_the_primary_key()
    {
        var target = await RunAsync();

        QueryPlan(target, "SELECT Type, Value FROM PartyContact WHERE PartyId = 'any' ORDER BY Type, Ordinal")
            .Should().Contain("USING INDEX sqlite_autoindex_PartyContact_1 (PartyId=?)");
    }

    /// <summary>DuckDB has deprecated the single-arrow lambda (x -> ...) and will reject it by default
    /// from its next release, so the whole transformation is run here the way that release will.</summary>
    [Fact]
    public async Task Uses_no_deprecated_lambda_syntax()
    {
        var target = Path.Combine(_workingDirectory, "no-arrow-lambdas.sqlite");
        IReadOnlyList<SqliteViewPart> parts =
        [
            new SqliteViewPart("disable-arrow-lambdas", "SET lambda_syntax = 'DISABLE_SINGLE_ARROW';", [], [], Required: true),
            .. SqliteViewDefinition.Parts
        ];

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(_sourcePath, target, parts, QueryDate));

        result.Tables.Select(table => table.Name).Should().Equal(SqliteViewDefinition.TableNames);
    }

    /// <summary>The extracts now carry each contact column as a comma-separated list. Every value in
    /// one is a contact of its own: trimmed, folded where it is an email, dropped where it is a
    /// sentinel or repeats an earlier one, and numbered in the order the source lists it.</summary>
    [Fact]
    public async Task Splits_each_contact_list_into_one_row_per_value()
    {
        var target = await RunAsync();

        Strings(target, "SELECT c.Type || '|' || c.Ordinal || '|' || c.Value " +
                        "FROM PartyContact c JOIN Party p ON p.Id = c.PartyId " +
                        "WHERE p.SourcePartyId='P1' ORDER BY c.Type, c.Ordinal")
            .Should().Equal(
                "email|1|alan.archer@example.test",
                "email|2|alan@archer-farm.test",
                "telephone|1|01392 000001",
                "telephone|2|01392 000011");

        Strings(target, "SELECT Telephone || '|' || Email FROM Party WHERE SourcePartyId='P1'")
            .Should().Equal(["01392 000001|alan.archer@example.test"],
                "Party carries the first value of each list, never the list itself");
    }

    /// <summary>Unlike names and addresses, contact lists are merged rather than one extract being
    /// preferred: the holder's values follow sam_party's, and one both extracts carry is held once,
    /// where sam_party lists it.</summary>
    [Fact]
    public async Task Merges_the_holder_contact_lists_after_sam_party_own()
    {
        var target = await RunAsync();

        Strings(target, "SELECT c.Type || '|' || c.Ordinal || '|' || c.Value " +
                        "FROM PartyContact c JOIN Party p ON p.Id = c.PartyId " +
                        "WHERE p.SourcePartyId='P3' ORDER BY c.Type, c.Ordinal")
            .Should().Equal(
                "email|1|carol@cooper.test",
                "email|2|c.cooper@holder.test",
                "telephone|1|01872 000003",
                "telephone|2|01872 000033");

        // Whose values come first is what decides the first value, so it is still sam_party's.
        Strings(target, "SELECT Telephone || '|' || Email FROM Party WHERE SourcePartyId='P3'")
            .Should().Equal(["01872 000003|carol@cooper.test"]);
    }

    [Fact]
    public async Task Normalises_the_casing_of_enum_like_values()
    {
        var target = await RunAsync();

        Strings(target, "SELECT CphType || '|' || UkInternalCode FROM Holding ORDER BY Cph")
            .Should().Equal(
                "permanent|England",
                "temporary|Scotland",
                "emergency|Northern Ireland",
                "permanent|Wales");
    }

    [Fact]
    public async Task Stores_dates_as_epoch_seconds()
    {
        var target = await RunAsync();

        Scalar(target, "SELECT StartDate FROM Holding WHERE Cph='01/234/5678'")
            .Should().Be(new DateTimeOffset(2025, 6, 1, 0, 0, 0, TimeSpan.Zero).ToUnixTimeSeconds());

        Scalar(target, "SELECT AnimalGroupFromDate FROM Herd WHERE Herdmark='AB1234'")
            .Should().Be(new DateTimeOffset(2008, 7, 16, 0, 0, 0, TimeSpan.Zero).ToUnixTimeSeconds());

        Strings(target, "SELECT typeof(StartDate) FROM Holding WHERE Cph='01/234/5678'")
            .Should().Equal(["integer"]);
    }

    [Fact]
    public async Task Leaves_the_end_of_an_open_record_null()
    {
        var target = await RunAsync();

        Scalar(target, "SELECT count(*) FROM Holding WHERE EndDate IS NOT NULL")
            .Should().Be(0L, "the extract carries only records that have not ended");
        Scalar(target, "SELECT count(*) FROM Herd WHERE AnimalGroupToDate IS NOT NULL")
            .Should().Be(0L);
    }

    [Fact]
    public async Task Never_materialises_a_holding_a_relationship_merely_mentions()
    {
        var target = await RunAsync();

        Scalar(target, "SELECT count(*) FROM Holding WHERE Cph='99/999/9999'")
            .Should().Be(0L, "a holder row referencing an unknown CPH must not create one");
    }

    [Fact]
    public async Task Excludes_herds_with_an_invalid_cphh_or_no_canonical_holding()
    {
        var target = await RunAsync();

        // CD5678 has a malformed CPHH; EF9012 is well formed but its CPH is not canonical.
        Strings(target, "SELECT Herdmark FROM Herd ORDER BY Herdmark").Should().Equal(["AB1234"]);
    }

    [Fact]
    public async Task Points_each_herd_at_the_holding_its_cphh_derives_from()
    {
        var target = await RunAsync();

        Strings(target, """
            SELECT h.Cph FROM Herd d JOIN Holding h ON h.Id = d.HoldingId WHERE d.Herdmark = 'AB1234'
            """)
            .Should().Equal(["01/234/5678"]);
    }

    [Fact]
    public async Task Deduplicates_animal_profiles_by_their_natural_key()
    {
        var target = await RunAsync();

        Scalar(target, """
            SELECT count(*)
            FROM HoldingAnimalProfile p
            JOIN Holding h ON h.Id = p.HoldingId
            WHERE h.Cph = '01/234/5678'
            """).Should().Be(1L);

        // The sentinel variants collapse, and '-' normalises away before the key is generated.
        Strings(target, "SELECT AnimalSpeciesCode || '|' || ifnull(AnimalProductionUsageCode,'<null>') " +
                        "FROM HoldingAnimalProfile WHERE AnimalSpeciesCode='01'")
            .Should().Equal(["01|<null>"]);
    }

    [Fact]
    public async Task Points_profiles_at_the_holding_for_the_trimmed_cph()
    {
        var target = await RunAsync();

        Strings(target, """
            SELECT h.Cph || '|' || p.AnimalSpeciesCode
            FROM HoldingAnimalProfile p
            JOIN Holding h ON h.Id = p.HoldingId
            WHERE p.AnimalSpeciesCode = '02'
            """).Should().Equal(["03/456/7890|02"]);

        Scalar(target, """
            SELECT count(*)
            FROM HoldingAnimalProfile p
            LEFT JOIN Holding h ON h.Id = p.HoldingId
            WHERE h.Id IS NULL
            """).Should().Be(0L);
    }

    [Fact]
    public async Task Creates_roles_only_where_party_holding_and_herd_all_resolve()
    {
        var target = await RunAsync();

        Strings(target, """
            SELECT p.SourcePartyId || '|' || h.Cph || '|' || r.Role
            FROM PartyRole r
            JOIN Party p ON p.Id = r.PartyId
            JOIN Holding h ON h.Id = r.HoldingId
            ORDER BY 1
            """)
            .Should().Equal(
                "P1|01/234/5678|keeper",
                "P1|01/234/5678|owner",
                "P2|01/234/5678|holder",
                "P2|02/345/6789|holder",
                "P5|01/234/5678|keeper");
    }

    [Fact]
    public async Task Leaves_herd_null_on_a_holding_level_holder_role()
    {
        var target = await RunAsync();

        Scalar(target, "SELECT count(*) FROM PartyRole WHERE Role='holder' AND HerdId IS NOT NULL")
            .Should().Be(0L);
        Scalar(target, "SELECT count(*) FROM PartyRole WHERE Role IN ('keeper','owner') AND HerdId IS NULL")
            .Should().Be(0L);
    }

    [Fact]
    public async Task Generates_uuid_shaped_ids_with_the_documented_version_and_variant()
    {
        var target = await RunAsync();

        Strings(target, "SELECT Id FROM Party")
            .Should().OnlyContain(id => IsVersion5Shaped(id));
    }

    [Fact]
    public async Task Generates_the_same_ids_for_the_same_snapshot()
    {
        var first = await RunAsync("first.sqlite");
        var second = await RunAsync("second.sqlite");

        foreach (var table in SqliteViewDefinition.TableNames)
        {
            var key = KeyColumn(table);

            Strings(first, $"SELECT {key} FROM {table} ORDER BY {key}")
                .Should().Equal(Strings(second, $"SELECT {key} FROM {table} ORDER BY {key}"),
                    "{0} ids must be stable across runs", table);
        }
    }

    [Fact]
    public async Task Produces_identical_content_for_the_same_snapshot()
    {
        var first = await RunAsync("content-first.sqlite");
        var second = await RunAsync("content-second.sqlite");

        // Stable ids are not enough: where a CPH has rows the ordering date cannot separate, every
        // column has to settle on the same row each time.
        foreach (var table in SqliteViewDefinition.TableNames)
        {
            Rows(second, table).Should().Equal(Rows(first, table),
                "{0} content must not vary between runs of one snapshot", table);
        }
    }

    /// <summary>The optimise stage types staging columns natively; the read model reads them
    /// through _txt VARCHAR views and declares its own output types, so a typed source must
    /// produce byte-identical content to the all-string source it came from.</summary>
    [Fact]
    public async Task Produces_the_same_read_model_from_typed_staging_columns()
    {
        var typedSource = Path.Combine(_workingDirectory, "staging-typed.duckdb");
        SamExtractFixture.Create(typedSource,
            omittedHoldingColumns: [],
            holdingColumnTypes: new Dictionary<string, string>
            {
                ["SAON_START_NUMBER"] = "BIGINT",
                ["UDPRN"] = "BIGINT",
                ["EASTING"] = "DOUBLE",
                ["NORTHING"] = "DOUBLE",
                ["FEATURE_ADDRESS_FROM_DATE"] = "TIMESTAMP",
                ["FEATURE_ADDRESS_TO_DATE"] = "TIMESTAMP"
            },
            herdColumnTypes: new Dictionary<string, string>
            {
                ["ANIMAL_GROUP_ID_MCH_FRM_DAT"] = "TIMESTAMP",
                ["ANIMAL_GROUP_ID_MCH_TO_DAT"] = "TIMESTAMP"
            });

        var target = Path.Combine(_workingDirectory, "typed.sqlite");

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(
            typedSource, target, SqliteViewDefinition.Parts, QueryDate));

        result.Tables.Should().HaveCount(SqliteViewDefinition.TableNames.Count);

        var baseline = await RunAsync("baseline.sqlite");

        foreach (var table in SqliteViewDefinition.TableNames.Where(name => name != "Holding"))
        {
            Rows(target, table).Should().Equal(Rows(baseline, table),
                "a typed staging column must read the same through the _txt view as the string it holds");
        }

        // Every holding but the tied-date one must be identical. The tie is settled on a row
        // fingerprint, and a DOUBLE column renders '300006.0' where the VARCHAR holds '300006', so
        // the fingerprint differs and either tied record may win - both are valid, provided the
        // whole row follows the winner.
        Rows(target, "Holding").Where(row => !row.Contains("04/567/8901"))
            .Should().Equal(Rows(baseline, "Holding").Where(row => !row.Contains("04/567/8901")),
                "only the documented-arbitrary tie-break may differ between staging types");

        foreach (var database in new[] { target, baseline })
        {
            Strings(database, "SELECT FeatureName || '|' || Street || '|' || Udprn " +
                              "FROM Holding WHERE Cph='04/567/8901'")
                .Should().ContainSingle()
                .Which.Should().BeOneOf("Tied Alpha|Alpha Street|80000006", "Tied Beta|Beta Street|80000007");
        }
    }

    [Fact]
    public async Task Settles_every_column_on_one_record_when_the_ordering_date_ties()
    {
        var target = await RunAsync();

        // Which of the tied records wins is arbitrary; that no column is taken from the other is not.
        Strings(target, "SELECT FeatureName || '|' || Street FROM Holding WHERE Cph='04/567/8901'")
            .Should().ContainSingle()
            .Which.Should().BeOneOf("Tied Alpha|Alpha Street", "Tied Beta|Beta Street");
    }

    /// <summary>The production case: the extract dropped ADDRESS_PK before the baseline snapshot was
    /// built, so the staging table has no such column at all - nothing was there for the merge to
    /// nullify. An attribute the extract does not carry reads as absent, not as a binder error.</summary>
    [Fact]
    public async Task Treats_a_column_the_extract_never_carried_as_absent()
    {
        var thinSource = Path.Combine(_workingDirectory, "staging-thin.duckdb");
        SamExtractFixture.Create(thinSource,
            omittedHoldingColumns: ["ADDRESS_PK", "UDPRN", "EASTING", "NORTHING"]);

        var target = Path.Combine(_workingDirectory, "thin.sqlite");

        var result = await Sut().WriteAsync(new SqliteViewWriteRequest(
            thinSource, target, SqliteViewDefinition.Parts, QueryDate));

        result.Tables.Should().HaveCount(SqliteViewDefinition.TableNames.Count);

        Strings(target, "SELECT Cph || '|' || ifnull(AddressPk,'<null>') || '|' || ifnull(Udprn,'<null>') " +
                        "FROM Holding ORDER BY Cph")
            .Should().Equal(
                "01/234/5678|<null>|<null>",
                "02/345/6789|<null>|<null>",
                "03/456/7890|<null>|<null>",
                "04/567/8901|<null>|<null>");

        // The columns the extract does carry are unaffected.
        Strings(target, "SELECT FeatureName FROM Holding WHERE Cph='01/234/5678'")
            .Should().Equal(["Main Farm"]);
    }

    [Fact]
    public async Task Leaves_the_source_database_untouched()
    {
        var before = Hash(_sourcePath);

        await RunAsync();

        Hash(_sourcePath).Should().Be(before, "the staging database is attached read-only");
    }

    [Fact]
    public async Task Creates_the_indexes_the_read_model_is_queried_through()
    {
        var target = await RunAsync();

        Strings(target, "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'ix_%' ORDER BY name")
            .Should().Equal(
                "ix_cts_open_location_cph",
                "ix_cts_open_location_keeper_email",
                "ix_cts_open_location_keeper_post_code",
                "ix_herd_holding",
                "ix_holding_cph",
                "ix_party_contact_type_value",
                "ix_party_email",
                "ix_party_role_herd_role",
                "ix_party_role_holding_role",
                "ix_party_role_party_role");
    }

    [Fact]
    public async Task Produces_a_file_any_sqlite_client_can_open()
    {
        var target = await RunAsync();

        Strings(target, "PRAGMA integrity_check").Should().Equal(["ok"]);
    }

    [Fact]
    public async Task Refuses_to_overwrite_an_existing_export()
    {
        var target = await RunAsync();

        var act = async () => await Sut().WriteAsync(new SqliteViewWriteRequest(
            _sourcePath, target, SqliteViewDefinition.Parts, QueryDate));

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*already exists*");
    }

    [Fact]
    public async Task Rejects_a_blank_table_name_in_the_reporting_contract()
    {
        var act = async () => await Sut().WriteAsync(new SqliteViewWriteRequest(
            _sourcePath,
            Path.Combine(_workingDirectory, "blank-table.sqlite"),
            [new SqliteViewPart("blank", "SELECT 1", [], [""], Required: true)],
            QueryDate));

        await act.Should().ThrowAsync<ArgumentException>().WithMessage("Table name is required*");
    }

    [Fact]
    public async Task Explains_a_missing_bundled_extension_rather_than_reporting_an_io_error()
    {
        var writer = new DuckDbSqliteViewWriter(
            Options.Create(new DuckDbConfiguration
            {
                SqliteExtensionPath = Path.Combine(_workingDirectory, "not-bundled.duckdb_extension")
            }),
            NullLogger<DuckDbSqliteViewWriter>.Instance);

        var act = async () => await writer.WriteAsync(new SqliteViewWriteRequest(
            _sourcePath,
            Path.Combine(_workingDirectory, "never-written.sqlite"),
            SqliteViewDefinition.Parts,
            QueryDate));

        (await act.Should().ThrowAsync<SqliteViewExtensionException>())
            .Which.Message.Should().NotContain("not-bundled", "the configured path is logged, not served");
    }

    private static bool IsVersion5Shaped(string id)
        => Guid.TryParse(id, out _) && id[14] == '5' && id[19] == '8';

    /// <summary>What uniquely names a row, for the tests that walk every table. The SAM tables carry
    /// a derived Id because other tables reference them; CtsOpenLocation and PartyContact have no
    /// dependants and use their natural keys instead.</summary>
    private static string KeyColumn(string table) => table switch
    {
        "CtsOpenLocation" => "LocationNumber",
        "PartyContact" => "PartyId || '|' || Type || '|' || Value",
        _ => "Id"
    };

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

    private static List<string> Rows(string databasePath, string table)
    {
        using var connection = Open(databasePath);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT * FROM {table} ORDER BY {KeyColumn(table)}";

        var rows = new List<string>();
        using var reader = command.ExecuteReader();

        while (reader.Read())
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(string.Join("|", values.Select(value => value is DBNull ? "<null>" : value.ToString())));
        }

        return rows;
    }

    /// <summary>How SQLite would run the query, as the detail lines of its plan.</summary>
    private static string QueryPlan(string databasePath, string sql)
    {
        using var connection = Open(databasePath);
        using var command = connection.CreateCommand();
        command.CommandText = $"EXPLAIN QUERY PLAN {sql}";

        var details = new List<string>();
        using var reader = command.ExecuteReader();

        while (reader.Read())
        {
            details.Add(reader.GetString(reader.GetOrdinal("detail")));
        }

        return string.Join(Environment.NewLine, details);
    }

    private static SqliteConnection Open(string databasePath)
    {
        var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadOnly");
        connection.Open();

        return connection;
    }

    private static string Hash(string path)
    {
        using var stream = File.OpenRead(path);

        return Convert.ToHexString(SHA256.HashData(stream));
    }
}

