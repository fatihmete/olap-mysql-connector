# Security policy

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately: open the **Security** tab of this
repository on GitHub and choose **Report a vulnerability**. Only the maintainers can read such a report.

Please include:

- the version of the connector (the `Git-Commit-Id` in the manifest of its jar), of Trino, and of StarRocks or Doris
- the catalog properties, **without passwords**
- what an attacker could do, and the steps to reproduce it

This is a small project without a guaranteed response time. Fixes are made for the latest version only.

## Where to report other problems

- Trino itself, including the MySQL connector this project is built on: see the Trino project.
- StarRocks and Apache Doris: see those projects.

## Before you deploy

Connections are not encrypted unless you configure it. See [TLS](DOCUMENTATION.md#tls).
