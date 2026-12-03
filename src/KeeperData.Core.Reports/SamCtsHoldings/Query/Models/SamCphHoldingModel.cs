using KeeperData.Core.Reports.Domain;

namespace KeeperData.Core.Reports.SamCtsHoldings.Query.Domain;

public class SamCphHoldingModel
{
    public required Cph Cph { get; set; }
    public required Dictionary<string, object?> Holding { get; set; }
    public required QueryResult Herd { get; set; }
    public required QueryResult Parties { get; set; }
    public required QueryResult Holders { get; set; }

    public string? AnimalSpeciesCode => Holding.GetValueOrDefault(DataFields.SamCphHoldingFields.AnimalSpeciesCode)?.ToString();

    /// <summary>
    /// FEATURE_NAME in SAM is the "Location name"
    /// </summary>
    public string? LocationName => Holding.GetValueOrDefault(DataFields.SamCphHoldingFields.FeatureName)?.ToString();

    public string[] GetEmailAddresses()
    {
        var emails1 = Parties.Data
            .SelectMany(x => ContactValues(x[DataFields.SamPartyFields.InternetEmailAddress]))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();

        var emails2 = Holders.Data
            .SelectMany(x => ContactValues(x[DataFields.SamCphHolderFields.InternetEmailAddress]))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();

        return [.. emails1.Union(emails2, StringComparer.OrdinalIgnoreCase).Order()];
    }

    public string[] GetPhoneNumbers()
    {
        var nos1 = Parties.Data
            .SelectMany(x => ContactValues(x[DataFields.SamPartyFields.TelephoneNumber])
                .Concat(ContactValues(x[DataFields.SamPartyFields.MobileNumber])))
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        var nos2 = Holders.Data
            .SelectMany(x => ContactValues(x[DataFields.SamCphHolderFields.TelephoneNumber])
                .Concat(ContactValues(x[DataFields.SamCphHolderFields.MobileNumber])))
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        return [.. nos1.Union(nos2, StringComparer.OrdinalIgnoreCase).Order()];
    }

    /// <summary>
    /// SAM carries each contact column as a comma-separated list, so its values are compared with
    /// CTS one by one rather than as the list they arrive in.
    /// </summary>
    private static string[] ContactValues(object? value)
        => value?.ToString()?.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries) ?? [];
}
