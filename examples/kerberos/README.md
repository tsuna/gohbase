# Keytab authentication with Kerberos

This example reads one row from a Kerberos-secured HBase cluster. It loads
credentials from a keytab and authenticates HBase RPC connections through
`gohbase.RegionDialer`.

The example expects:

- An HBase service principal of the form `hbase/<hostname>@REALM`, with the
  advertised server hostnames matching the principal hostnames.
- `hbase.rpc.protection=authentication` and AES Kerberos session keys. This
  mode authenticates the peers and leaves RPC traffic unencrypted.
- A ZooKeeper quorum reachable by gohbase without ZooKeeper SASL authentication.
- A client keytab and permission to read the target table.

From the repository root, substitute your own configuration and test row:

```sh
cd examples/kerberos
go run . \
  -zk zk.example.com:2181 \
  -principal reader@EXAMPLE.COM \
  -keytab /path/to/reader.keytab \
  -krb5-conf /path/to/krb5.conf \
  -table example_table \
  -row example_row
```

The dialer sends the Kerberos RPC preamble and completes the [SASL GSSAPI
exchange][rfc4752]. The returned connection strips gohbase's simple-auth
preamble from the first write and forwards its protobuf connection header.
The adapter depends on gohbase sending the preamble and header in one write.

[rfc4752]: https://www.rfc-editor.org/rfc/rfc4752
