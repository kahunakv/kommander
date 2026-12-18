
namespace Kommander.Tests;

/// <summary>
/// The temporary directories of one test. They are deleted when the test class is disposed, which
/// xUnit does after the test method has returned.
///
/// <para><b>Why not in the test's own <c>finally</c>.</b> A test that opens a WAL with
/// <c>using</c> and deletes the directory in a <c>finally</c> block deletes it while the WAL is still
/// open: the <c>using</c> closes the WAL only when the method returns, after the block. Linux removes
/// the directory entry of an open file. Windows refuses to delete an open file, so every such test
/// failed there with "the process cannot access the file". When the class is disposed, the WAL has
/// been closed, and the delete succeeds on both.</para>
///
/// <para>A delete that still fails is not hidden: it fails the test, because it means that something
/// kept a file open after the test ended.</para>
/// </summary>
internal sealed class TestTempDirectories : IDisposable
{
    private readonly List<string> paths = [];

    /// <summary>Creates an empty directory under the system temp path, with a unique name that starts with <paramref name="prefix"/>.</summary>
    public string Create(string prefix)
    {
        string path = Path.Combine(Path.GetTempPath(), $"{prefix}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        paths.Add(path);
        return path;
    }

    public void Dispose()
    {
        foreach (string path in paths)
        {
            if (Directory.Exists(path))
                Directory.Delete(path, recursive: true);
        }

        paths.Clear();
    }
}
