-- SAM extracts -> normalised SQLite read model.
--
-- The caller owns the connection: the SQLite extension is loaded from a vendored path, the source
-- database is attached read-only as "source", and the target is attached as "target". To run this by
-- hand in the duckdb CLI, execute these first:
--
--   LOAD '<path>/sqlite_scanner.duckdb_extension';
--   ATTACH '<path>/staging.duckdb' AS source (READ_ONLY);
--   ATTACH '<path>/krds-db.sqlite' AS target (TYPE sqlite);
--   USE source;
--
-- and afterwards:
--
--   CHECKPOINT target;
--   DETACH target;

DROP TABLE IF EXISTS target.PartyRole;
DROP TABLE IF EXISTS target.HoldingAnimalProfile;
DROP TABLE IF EXISTS target.Herd;
DROP TABLE IF EXISTS target.Holding;
DROP TABLE IF EXISTS target.PartyContact;
DROP TABLE IF EXISTS target.Party;

CREATE TABLE target.Party (
    Id TEXT PRIMARY KEY,
    SourcePartyId TEXT NOT NULL UNIQUE,
    PersonTitle TEXT,
    GivenName TEXT,
    GivenName2 TEXT,
    Initials TEXT,
    FamilyName TEXT,
    OrganisationName TEXT,
    -- The first of each of the party's contact lists. PartyContact holds every value.
    Telephone TEXT,
    Mobile TEXT,
    Email TEXT,
    AddressLine1 TEXT,
    AddressStreet TEXT,
    AddressTown TEXT,
    AddressLocality TEXT,
    AddressNation TEXT,
    AddressPostcode TEXT,
    AddressCountryCode TEXT,
    Roles TEXT
);

-- One row per contact value. The extracts carry TELEPHONE_NUMBER, MOBILE_NUMBER and
-- INTERNET_EMAIL_ADDRESS as comma-separated lists, so a party can have several of each. Ordinal is
-- the value's 1-based position in its list. Nothing references this table, so it is keyed on what
-- identifies a value rather than on a derived Id.
CREATE TABLE target.PartyContact (
    PartyId TEXT NOT NULL,
    Type TEXT NOT NULL CHECK (Type IN ('email', 'telephone', 'mobile')),
    Value TEXT NOT NULL,
    Ordinal INTEGER NOT NULL,
    PRIMARY KEY (PartyId, Type, Value)
);

CREATE TABLE target.Holding (
    Id TEXT PRIMARY KEY,
    Cph TEXT NOT NULL UNIQUE,
    FeatureName TEXT,
    CphType TEXT,
    StartDate INTEGER,
    EndDate INTEGER,
    AddressPk TEXT,
    SaonStartNumber TEXT,
    SaonStartNumberSuffix TEXT,
    SaonEndNumber TEXT,
    SaonEndNumberSuffix TEXT,
    SaonDescription TEXT,
    PaonStartNumber TEXT,
    PaonStartNumberSuffix TEXT,
    PaonEndNumber TEXT,
    PaonEndNumberSuffix TEXT,
    PaonDescription TEXT,
    Street TEXT,
    Town TEXT,
    Locality TEXT,
    UkInternalCode TEXT,
    Postcode TEXT,
    CountryCode TEXT,
    Udprn INTEGER,
    Easting INTEGER,
    Northing INTEGER,
    OsMapReference TEXT
);

CREATE TABLE target.Herd (
    Id TEXT PRIMARY KEY,
    HoldingId TEXT NOT NULL,
    Herdmark TEXT NOT NULL,
    Cphh TEXT NOT NULL,
    AnimalSpeciesCode TEXT,
    AnimalPurposeCode TEXT,
    DiseaseType TEXT,
    Intervals TEXT,
    IntervalUnitOfTime TEXT,
    MovementRestrictionReasonCode TEXT,
    AnimalGroupFromDate INTEGER,
    AnimalGroupToDate INTEGER,
    UNIQUE (Herdmark, Cphh)
);

CREATE TABLE target.HoldingAnimalProfile (
    Id TEXT PRIMARY KEY,
    HoldingId TEXT NOT NULL,
    AnimalSpeciesCode TEXT NOT NULL,
    AnimalProductionUsageCode TEXT,
    DiseaseType TEXT,
    Interval TEXT,
    IntervalUnitOfTime TEXT,
    UNIQUE (HoldingId, AnimalSpeciesCode, AnimalProductionUsageCode, DiseaseType, Interval, IntervalUnitOfTime)
);

CREATE TABLE target.PartyRole (
    Id TEXT PRIMARY KEY,
    PartyId TEXT NOT NULL,
    HoldingId TEXT NOT NULL,
    HerdId TEXT,
    Role TEXT NOT NULL CHECK (Role IN ('owner', 'holder', 'keeper')),
    UNIQUE (PartyId, HoldingId, HerdId, Role)
);

-- The optimise stage writes typed parquet, so a staging column may arrive as BIGINT, TIMESTAMP or
-- BOOLEAN rather than VARCHAR - and which type a column lands on is data-dependent. Every staging
-- table is therefore read through a _txt view that casts all of its columns to VARCHAR, so the
-- semantics below - string_split, regexp_matches, sentinel handling, the record_order fingerprint -
-- see the same text whatever type the parquet carried, and one logical snapshot produces one read
-- model. COLUMNS(*) keeps the views drift-proof: a column added to or dropped from a staging table
-- passes through without a change here.
--
-- Typed output is declared on the target schema instead of inherited from staging: a column the
-- read model wants as a number (Udprn, Easting, Northing) is INTEGER on the target and crossed via
-- TRY_CAST at the value boundary, so the output type is fixed even where the staging column is
-- still VARCHAR.
--
-- A dataset joining this read model in future adds its own <table>_txt view here and reads it in
-- place of the staging table.
CREATE OR REPLACE TEMP VIEW sam_party_txt AS SELECT COLUMNS(*)::VARCHAR FROM sam_party;
CREATE OR REPLACE TEMP VIEW sam_cph_holder_txt AS SELECT COLUMNS(*)::VARCHAR FROM sam_cph_holder;
CREATE OR REPLACE TEMP VIEW sam_herd_txt AS SELECT COLUMNS(*)::VARCHAR FROM sam_herd;
CREATE OR REPLACE TEMP VIEW sam_cph_holdings_txt AS SELECT COLUMNS(*)::VARCHAR FROM sam_cph_holdings;

-- The source extracts do not carry a database primary key, so IDs are derived
-- from stable source keys. This is SHA-1 name-derived and UUID-shaped, with
-- RFC 4122 version/variant bits set for interoperability.
CREATE OR REPLACE TEMP MACRO source_digest(kind, source_key) AS (
    sha1('sam-read-model-v1|' || kind || '|' || source_key)
);

CREATE OR REPLACE TEMP MACRO source_guid(kind, source_key) AS (
    CASE WHEN source_key IS NULL THEN NULL ELSE
        concat(
            substr(source_digest(kind, source_key), 1, 8), '-',
            substr(source_digest(kind, source_key), 9, 4), '-',
            '5', substr(source_digest(kind, source_key), 14, 3), '-',
            '8', substr(source_digest(kind, source_key), 18, 3), '-',
            substr(source_digest(kind, source_key), 21, 12)
        )
    END
);

CREATE OR REPLACE TEMP MACRO holding_guid(cph) AS (
    source_guid('holding', cph)
);

-- Source extracts use a single hyphen and empty strings as missing-value
-- sentinels. Keep source identifiers separate and normalise descriptive data.
CREATE OR REPLACE TEMP MACRO null_dash(value) AS (
    NULLIF(NULLIF(NULLIF(trim(value), ''), '-'), ',')
);

-- Words the source writes in place of a value. Compared lower-cased because the
-- extracts are inconsistent about capitalisation.
CREATE OR REPLACE TEMP MACRO null_placeholder(value) AS (
    CASE
        WHEN lower(trim(value)) IN ('unknown', 'not known', 'notknown', 'no organisation name')
        THEN NULL
        ELSE null_dash(value)
    END
);

-- DuckDB has no initcap. Word-wise, so a multi-word value keeps every initial.
--
-- Every lambda in this script uses the lambda keyword: DuckDB has deprecated the single-arrow form
-- (x -> ...) and will stop accepting it by default, which would fail the read model on an upgrade.
CREATE OR REPLACE TEMP MACRO title_case(value) AS (
    CASE WHEN null_dash(value) IS NULL THEN NULL ELSE
        array_to_string(
            list_transform(
                string_split(lower(null_dash(value)), ' '),
                lambda word: CASE WHEN length(word) = 0 THEN word
                                  ELSE upper(word[1]) || word[2:] END
            ),
            ' '
        )
    END
);

-- Dates are carried as text and are date-only with no zone, so they are read as
-- UTC to preserve the calendar date. TRY_CAST keeps an unparsable value from
-- failing the run.
CREATE OR REPLACE TEMP MACRO epoch_seconds(value) AS (
    epoch(TRY_CAST(null_dash(value) AS TIMESTAMP))::BIGINT
);

-- The contact columns are comma-separated lists, and each value in one is judged on its own: trimmed,
-- and dropped where it is a sentinel, so ' a , - ,' is the single value 'a'. A null column is an
-- empty list rather than a null one, so lists can be concatenated without a guard.
CREATE OR REPLACE TEMP MACRO contact_values(value) AS (
    list_filter(
        list_transform(string_split(COALESCE(value, ''), ','), lambda token: null_dash(token)),
        lambda token: token IS NOT NULL)
);

-- Email is looked up, not just displayed, and the source capitalises it inconsistently. The obvious
-- fixes are both unavailable here: DuckDB rejects CREATE INDEX ... COLLATE, and a column-level
-- COLLATE NOCASE is accepted but dropped on the way into SQLite, so the index would silently stay
-- case-sensitive. Folding each stored value keeps ix_party_contact_type_value usable for an
-- equality match; callers lower-case the term they search for. Matching NOCASE instead costs a
-- full scan.
CREATE OR REPLACE TEMP MACRO email_values(value) AS (
    list_transform(contact_values(value), lambda token: lower(token))
);

-- Drops a value where it repeats, so each keeps the position it was first listed at. list_distinct
-- would not do: it makes no promise about order, and the first value is the one Party carries.
CREATE OR REPLACE TEMP MACRO distinct_in_order(items) AS (
    list_filter(items, lambda item, position: list_position(items, item) = position)
);

CREATE OR REPLACE TEMP MACRO valid_cphh(value) AS (
    regexp_matches(value, '^[0-9]{2}/[0-9]{3}/[0-9]{4}/[0-9]{2}$')
);

CREATE OR REPLACE TEMP VIEW normalized_role_party_ids AS
SELECT DISTINCT trim(token) AS PARTY_ID
FROM sam_herd_txt,
     UNNEST(string_split(COALESCE(KEEPER_PARTY_IDS, ''), ',')) AS split(token)
WHERE trim(token) <> ''
UNION
SELECT DISTINCT trim(token) AS PARTY_ID
FROM sam_herd_txt,
     UNNEST(string_split(COALESCE(OWNER_PARTY_IDS, ''), ',')) AS split(token)
WHERE trim(token) <> '';

CREATE OR REPLACE TEMP VIEW normalized_party AS
-- Sentinels are normalised before the fallback, not after. The source ticket coalesced the raw
-- values, which let a '-' in sam_party mask a real name in sam_cph_holder and then normalise away to
-- null - losing data that was present. A sentinel means "absent", so it must never win.
SELECT
    ids.PARTY_ID,
    COALESCE(null_dash(p.PERSON_TITLE), null_dash(h.PERSON_TITLE)) AS PERSON_TITLE,
    COALESCE(null_dash(p.PERSON_GIVEN_NAME), null_dash(h.PERSON_GIVEN_NAME)) AS PERSON_GIVEN_NAME,
    COALESCE(null_dash(p.PERSON_GIVEN_NAME2), null_dash(h.PERSON_GIVEN_NAME2)) AS PERSON_GIVEN_NAME2,
    COALESCE(null_dash(p.PERSON_INITIALS), null_dash(h.PERSON_INITIALS)) AS PERSON_INITIALS,
    COALESCE(null_dash(p.PERSON_FAMILY_NAME), null_dash(h.PERSON_FAMILY_NAME)) AS PERSON_FAMILY_NAME,
    COALESCE(null_placeholder(p.ORGANISATION_NAME), null_placeholder(h.ORGANISATION_NAME)) AS ORGANISATION_NAME,
    -- Contact details are lists, so the two extracts are merged rather than one chosen: sam_party's
    -- values first, then any the holder adds. The first value is therefore still sam_party's where
    -- it has one and the holder's where it does not, exactly as the fallback above picks.
    distinct_in_order(contact_values(p.TELEPHONE_NUMBER) || contact_values(h.TELEPHONE_NUMBER)) AS TELEPHONE_NUMBERS,
    distinct_in_order(contact_values(p.MOBILE_NUMBER) || contact_values(h.MOBILE_NUMBER)) AS MOBILE_NUMBERS,
    distinct_in_order(email_values(p.INTERNET_EMAIL_ADDRESS) || email_values(h.INTERNET_EMAIL_ADDRESS)) AS EMAIL_ADDRESSES,
    COALESCE(null_dash(p.PAON_DESCRIPTION), null_dash(h.PAON_DESCRIPTION)) AS PAON_DESCRIPTION,
    COALESCE(null_dash(p.STREET), null_dash(h.STREET)) AS STREET,
    COALESCE(null_dash(p.TOWN), null_dash(h.TOWN)) AS TOWN,
    COALESCE(null_dash(p.LOCALITY), null_dash(h.LOCALITY)) AS LOCALITY,
    COALESCE(title_case(p.UK_INTERNAL_CODE), title_case(h.UK_INTERNAL_CODE)) AS UK_INTERNAL_CODE,
    COALESCE(null_dash(p.POSTCODE), null_dash(h.POSTCODE)) AS POSTCODE,
    COALESCE(null_dash(p.COUNTRY_CODE), null_dash(h.COUNTRY_CODE)) AS COUNTRY_CODE,
    p.ROLES
FROM (
    SELECT PARTY_ID FROM sam_party_txt
    UNION
    SELECT PARTY_ID FROM sam_cph_holder_txt
    UNION
    SELECT PARTY_ID FROM normalized_role_party_ids
) ids
LEFT JOIN sam_party_txt p USING (PARTY_ID)
LEFT JOIN sam_cph_holder_txt h USING (PARTY_ID);

INSERT INTO target.Party
SELECT
    source_guid('party', PARTY_ID),
    PARTY_ID,
    null_dash(PERSON_TITLE),
    null_dash(PERSON_GIVEN_NAME),
    null_dash(PERSON_GIVEN_NAME2),
    null_dash(PERSON_INITIALS),
    null_dash(PERSON_FAMILY_NAME),
    null_dash(ORGANISATION_NAME),
    TELEPHONE_NUMBERS[1],
    MOBILE_NUMBERS[1],
    EMAIL_ADDRESSES[1],
    null_dash(PAON_DESCRIPTION),
    null_dash(STREET),
    null_dash(TOWN),
    null_dash(LOCALITY),
    null_dash(UK_INTERNAL_CODE),
    null_dash(POSTCODE),
    null_dash(COUNTRY_CODE),
    null_dash(ROLES)
FROM normalized_party;

-- The three lists are unnested in one pass over normalized_party rather than one pass each. Rows go
-- in in key order: SQLite then appends to the primary key's index rather than inserting all over it,
-- which is markedly cheaper, and a party's contacts sit together for the API, which reads them by
-- party.
INSERT INTO target.PartyContact
SELECT
    source_guid('party', party.PARTY_ID),
    list.Type,
    contact.Value,
    contact.Ordinal
FROM normalized_party party,
     UNNEST([
         {'Type': 'telephone', 'Values': party.TELEPHONE_NUMBERS},
         {'Type': 'mobile', 'Values': party.MOBILE_NUMBERS},
         {'Type': 'email', 'Values': party.EMAIL_ADDRESSES}
     ]) AS lists(list),
     UNNEST(list.Values) WITH ORDINALITY AS contact(Value, Ordinal)
ORDER BY 1, 2, 3;

-- The extract may omit an attribute column entirely rather than carrying it as blanks. The merge
-- can only nullify a column some earlier file carried: one dropped before the baseline was built -
-- ADDRESS_PK in production - never reaches the snapshot, so the staging table lacks it and a bare
-- reference fails to bind. UNION ALL BY NAME against an empty row supplies every attribute column
-- the read model consumes, NULL where the extract does not carry it. CPH is deliberately not
-- supplied: an extract with no key is not holdings data, and the run should fail on that rather
-- than emit an empty population.
CREATE OR REPLACE TEMP VIEW sam_cph_holdings_attributed AS
SELECT *
FROM sam_cph_holdings_txt
UNION ALL BY NAME
SELECT
    NULL AS FEATURE_NAME,
    NULL AS CPH_TYPE,
    NULL AS ADDRESS_PK,
    NULL AS SAON_START_NUMBER,
    NULL AS SAON_START_NUMBER_SUFFIX,
    NULL AS SAON_END_NUMBER,
    NULL AS SAON_END_NUMBER_SUFFIX,
    NULL AS SAON_DESCRIPTION,
    NULL AS PAON_START_NUMBER,
    NULL AS PAON_START_NUMBER_SUFFIX,
    NULL AS PAON_END_NUMBER,
    NULL AS PAON_END_NUMBER_SUFFIX,
    NULL AS PAON_DESCRIPTION,
    NULL AS STREET,
    NULL AS TOWN,
    NULL AS LOCALITY,
    NULL AS UK_INTERNAL_CODE,
    NULL AS POSTCODE,
    NULL AS COUNTRY_CODE,
    NULL AS UDPRN,
    NULL AS EASTING,
    NULL AS NORTHING,
    NULL AS OS_MAP_REFERENCE,
    NULL AS ANIMAL_SPECIES_CODE,
    NULL AS ANIMAL_PRODUCTION_USAGE_CODE,
    NULL AS DISEASE_TYPE,
    NULL AS INTERVAL,
    NULL AS INTERVAL_UNIT_OF_TIME,
    NULL AS FEATURE_ADDRESS_FROM_DATE,
    NULL AS FEATURE_ADDRESS_TO_DATE
WHERE FALSE;

-- sam_cph_holdings is the canonical holding population. Relationship extracts may reference CPHs
-- absent from this snapshot; those references are intentionally not materialised below.
CREATE OR REPLACE TEMP VIEW normalized_holding_cph AS
SELECT DISTINCT null_dash(CPH) AS Cph
FROM sam_cph_holdings_attributed
WHERE null_dash(CPH) IS NOT NULL;

-- Every source row for a CPH is current: the extract filters out ended records, so a CPH with
-- several rows has several concurrent features rather than a history. FEATURE_ADDRESS_FROM_DATE is
-- therefore a deterministic tie-break, not a currency rule - which is the point, because any_value
-- could return different values between runs for identical input. arg_max skips rows whose argument
-- is null, so each column takes the most recent value it actually has.
--
-- The date alone does not settle it: rows can share one. The row fingerprint breaks those ties, and
-- being row-level rather than value-level it settles every column on the same row. The leading flag
-- keeps an undated row from outranking a dated one, which a bare concatenation would do because '|'
-- sorts above the digits a date starts with.
CREATE OR REPLACE TEMP VIEW holding_source AS
SELECT
    h.*,
    concat(
        CASE WHEN h.FEATURE_ADDRESS_FROM_DATE IS NULL THEN '0' ELSE '1' END,
        COALESCE(h.FEATURE_ADDRESS_FROM_DATE, ''), '|',
        md5(to_json(h)::VARCHAR)
    ) AS record_order
FROM sam_cph_holdings_attributed h;

CREATE OR REPLACE TEMP VIEW holding_attributes AS
SELECT
    null_dash(CPH) AS Cph,
    arg_max(null_placeholder(FEATURE_NAME), record_order) AS FeatureName,
    arg_max(lower(null_dash(CPH_TYPE)), record_order) AS CphType,
    max(epoch_seconds(FEATURE_ADDRESS_FROM_DATE)) AS StartDate,
    arg_max(epoch_seconds(FEATURE_ADDRESS_TO_DATE), record_order) AS EndDate,
    arg_max(null_dash(ADDRESS_PK), record_order) AS AddressPk,
    arg_max(null_dash(SAON_START_NUMBER), record_order) AS SaonStartNumber,
    arg_max(null_dash(SAON_START_NUMBER_SUFFIX), record_order) AS SaonStartNumberSuffix,
    arg_max(null_dash(SAON_END_NUMBER), record_order) AS SaonEndNumber,
    arg_max(null_dash(SAON_END_NUMBER_SUFFIX), record_order) AS SaonEndNumberSuffix,
    arg_max(null_dash(SAON_DESCRIPTION), record_order) AS SaonDescription,
    arg_max(null_dash(PAON_START_NUMBER), record_order) AS PaonStartNumber,
    arg_max(null_dash(PAON_START_NUMBER_SUFFIX), record_order) AS PaonStartNumberSuffix,
    arg_max(null_dash(PAON_END_NUMBER), record_order) AS PaonEndNumber,
    arg_max(null_dash(PAON_END_NUMBER_SUFFIX), record_order) AS PaonEndNumberSuffix,
    arg_max(null_dash(PAON_DESCRIPTION), record_order) AS PaonDescription,
    arg_max(null_dash(STREET), record_order) AS Street,
    arg_max(null_dash(TOWN), record_order) AS Town,
    arg_max(null_dash(LOCALITY), record_order) AS Locality,
    arg_max(title_case(UK_INTERNAL_CODE), record_order) AS UkInternalCode,
    arg_max(null_dash(POSTCODE), record_order) AS Postcode,
    arg_max(null_dash(COUNTRY_CODE), record_order) AS CountryCode,
    -- The address numbers are INTEGER on the target. The cast goes via DOUBLE because a DOUBLE
    -- staging column renders '300002.0', which BIGINT's parser rejects; a value that is not numeric
    -- at all still lands NULL, so the most recent row that actually carries a number wins, as with
    -- the sentinels.
    arg_max(TRY_CAST(TRY_CAST(null_dash(UDPRN) AS DOUBLE) AS BIGINT), record_order) AS Udprn,
    arg_max(TRY_CAST(TRY_CAST(null_dash(EASTING) AS DOUBLE) AS BIGINT), record_order) AS Easting,
    arg_max(TRY_CAST(TRY_CAST(null_dash(NORTHING) AS DOUBLE) AS BIGINT), record_order) AS Northing,
    arg_max(null_dash(OS_MAP_REFERENCE), record_order) AS OsMapReference
FROM holding_source
WHERE null_dash(CPH) IS NOT NULL
GROUP BY null_dash(CPH);

INSERT INTO target.Holding
SELECT
    holding_guid(h.Cph),
    h.Cph,
    a.FeatureName,
    a.CphType,
    a.StartDate,
    a.EndDate,
    a.AddressPk,
    a.SaonStartNumber,
    a.SaonStartNumberSuffix,
    a.SaonEndNumber,
    a.SaonEndNumberSuffix,
    a.SaonDescription,
    a.PaonStartNumber,
    a.PaonStartNumberSuffix,
    a.PaonEndNumber,
    a.PaonEndNumberSuffix,
    a.PaonDescription,
    a.Street,
    a.Town,
    a.Locality,
    a.UkInternalCode,
    a.Postcode,
    a.CountryCode,
    a.Udprn,
    a.Easting,
    a.Northing,
    a.OsMapReference
FROM normalized_holding_cph h
LEFT JOIN holding_attributes a ON a.Cph = h.Cph;

-- Rows sharing a herdmark and CPHH all carry the same dates, the upstream extract having already
-- collapsed them, so there is nothing to order by. min is arbitrary but stable, which is what the
-- ticket asks for where no precedence is defined.
CREATE OR REPLACE TEMP VIEW normalized_herd AS
SELECT
    HERDMARK,
    CPHH,
    left(CPHH, 11) AS Cph,
    min(null_dash(ANIMAL_SPECIES_CODE)) AS AnimalSpeciesCode,
    min(null_dash(ANIMAL_PURPOSE_CODE)) AS AnimalPurposeCode,
    min(null_dash(DISEASE_TYPE)) AS DiseaseType,
    min(null_dash(INTERVALS)) AS Intervals,
    min(null_dash(INTERVAL_UNIT_OF_TIME)) AS IntervalUnitOfTime,
    min(null_dash(MOVEMENT_RSTRCTN_RSN_CODE)) AS MovementRestrictionReasonCode,
    min(epoch_seconds(ANIMAL_GROUP_ID_MCH_FRM_DAT)) AS AnimalGroupFromDate,
    max(epoch_seconds(ANIMAL_GROUP_ID_MCH_TO_DAT)) AS AnimalGroupToDate
FROM sam_herd_txt
WHERE CPHH IS NOT NULL
    AND valid_cphh(CPHH)
GROUP BY HERDMARK, CPHH;

INSERT INTO target.Herd
SELECT
    source_guid('herd', h.HERDMARK || '|' || h.CPHH),
    holding_guid(h.Cph),
    h.HERDMARK,
    h.CPHH,
    h.AnimalSpeciesCode,
    h.AnimalPurposeCode,
    h.DiseaseType,
    h.Intervals,
    h.IntervalUnitOfTime,
    h.MovementRestrictionReasonCode,
    h.AnimalGroupFromDate,
    h.AnimalGroupToDate
FROM normalized_herd h
JOIN normalized_holding_cph holding ON holding.Cph = h.Cph;

CREATE OR REPLACE TEMP VIEW normalized_holding_animal_profile AS
SELECT DISTINCT
    null_dash(CPH) AS Cph,
    null_dash(ANIMAL_SPECIES_CODE) AS AnimalSpeciesCode,
    null_dash(ANIMAL_PRODUCTION_USAGE_CODE) AS AnimalProductionUsageCode,
    null_dash(DISEASE_TYPE) AS DiseaseType,
    null_dash(INTERVAL) AS Interval,
    null_dash(INTERVAL_UNIT_OF_TIME) AS IntervalUnitOfTime
FROM sam_cph_holdings_attributed
WHERE null_dash(CPH) IS NOT NULL
  AND null_dash(ANIMAL_SPECIES_CODE) IS NOT NULL;

INSERT INTO target.HoldingAnimalProfile
SELECT
    source_guid(
        'holding-animal-profile',
        profile.Cph || '|' || profile.AnimalSpeciesCode || '|' || COALESCE(profile.AnimalProductionUsageCode, '') || '|' ||
        COALESCE(profile.DiseaseType, '') || '|' || COALESCE(profile.Interval, '') || '|' || COALESCE(profile.IntervalUnitOfTime, '')
    ),
    holding_guid(profile.Cph),
    profile.AnimalSpeciesCode,
    profile.AnimalProductionUsageCode,
    profile.DiseaseType,
    profile.Interval,
    profile.IntervalUnitOfTime
FROM normalized_holding_animal_profile profile
JOIN normalized_holding_cph holding ON holding.Cph = profile.Cph;

CREATE OR REPLACE TEMP VIEW normalized_party_role AS
SELECT DISTINCT
    PARTY_ID,
    trim(token) AS Cph,
    NULL AS HerdId,
    'holder' AS Role
FROM sam_cph_holder_txt,
     UNNEST(string_split(CPHS, ',')) AS split(token)
WHERE CPHS IS NOT NULL AND trim(token) <> ''
UNION
SELECT DISTINCT
    trim(token) AS PARTY_ID,
    left(CPHH, 11) AS Cph,
    source_guid('herd', HERDMARK || '|' || CPHH) AS HerdId,
    'keeper' AS Role
FROM sam_herd_txt,
     UNNEST(string_split(COALESCE(KEEPER_PARTY_IDS, ''), ',')) AS split(token)
WHERE trim(token) <> ''
    AND valid_cphh(CPHH)
UNION
SELECT DISTINCT
    trim(token) AS PARTY_ID,
    left(CPHH, 11) AS Cph,
    source_guid('herd', HERDMARK || '|' || CPHH) AS HerdId,
    'owner' AS Role
FROM sam_herd_txt,
     UNNEST(string_split(COALESCE(OWNER_PARTY_IDS, ''), ',')) AS split(token)
WHERE trim(token) <> ''
    AND valid_cphh(CPHH);

INSERT INTO target.PartyRole
SELECT
    source_guid('party-role', role.PARTY_ID || '|' || role.Cph || '|' || COALESCE(role.HerdId, '') || '|' || role.Role),
    source_guid('party', role.PARTY_ID),
    holding_guid(role.Cph),
    role.HerdId,
    role.Role
FROM normalized_party_role role
JOIN normalized_party party ON party.PARTY_ID = role.PARTY_ID
JOIN normalized_holding_cph holding ON holding.Cph = role.Cph
LEFT JOIN target.Herd herd ON herd.Id = role.HerdId
WHERE role.HerdId IS NULL
    OR herd.Id IS NOT NULL;

CREATE INDEX ix_party_email ON target.main.Party (Email);
CREATE INDEX ix_party_contact_type_value ON target.main.PartyContact (Type, Value);
CREATE INDEX ix_holding_cph ON target.main.Holding (Cph);
CREATE INDEX ix_herd_holding ON target.main.Herd (HoldingId);
CREATE INDEX ix_party_role_herd_role ON target.main.PartyRole (HerdId, Role);
CREATE INDEX ix_party_role_holding_role ON target.main.PartyRole (HoldingId, Role);
CREATE INDEX ix_party_role_party_role ON target.main.PartyRole (PartyId, Role);
