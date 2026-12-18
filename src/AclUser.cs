namespace My_Redis;

public sealed record AclUserSnapshot(
    string Name, bool Enabled, bool NoPass, string[] PasswordHashes);

internal sealed class AclUser(string name, bool enabled = false, bool noPass = false)
{
    public string Name { get; } = name;
    public bool Enabled { get; set; } = enabled;
    public bool NoPass { get; set; } = noPass;
    public HashSet<string> PasswordHashes { get; } = new(StringComparer.Ordinal);

    public AclUserSnapshot Snapshot() =>
        new(Name, Enabled, NoPass, PasswordHashes.ToArray());
}
