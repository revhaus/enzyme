# Security

Please report vulnerabilities privately through GitHub: the repository's **Security** tab, "Report a
vulnerability" (private vulnerability reporting). Do not open a public issue for them.

Supported versions: the latest release. Fixes for an older `0.y` line are released as a patch of that line
when the problem is serious and the line is still in use (docs/RELEASING.md, "Patch releases").

Enzyme runs inside Spark with Spark's privileges and reads only the data of the queries it accelerates; it
opens no network connections and writes no files of its own.
