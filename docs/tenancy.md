# Tenancy and authorization

## `tenantId` is a business partition, not a security boundary

`tenantId` is not derived from any caller identity: any authenticated client
can address any tenant. Enforcing which caller may touch which tenant is the
calling application's job.

## The two token scopes

- **read-only** — `PERMISSION_DENIED` on the 7 write RPCs: `putDocument`,
  `deleteDocument`, `putNode` / `putNodes`, `addEdge` / `addEdges`,
  `deleteEdge`, the uploads (`uploadFile` / `uploadFileChunked` /
  `uploadFileStream`) and `deleteFile`. Every read works.
- **admin** — the scope of `rocia-idp`'s account-management API — is refused on
  **all 23 RPCs**, reads included.

A read that unexpectedly returns `PERMISSION_DENIED` almost always means the
token came from the admin account. A fresh token carries the same scope, so
`PERMISSION_DENIED` is never worth retrying.

## Listing tenants

`listTenants` is the only call not scoped to a tenant. It returns a
`Page<String>` under the usual [pagination](pagination.md) rules:

```java
String cursor = null;
do {
    Page<String> page = client.listTenants(100, cursor).join();
    page.items().forEach(tenantId -> System.out.println("tenant = " + tenantId));
    cursor = page.nextCursor().orElse(null);
} while (cursor != null);
```

**A tenant appears only after a write has committed data under it**, never
before; a call rejected before storage registers nothing. Once a tenant's last
document, node, edge and file are gone it stays listed until the server's
garbage collection runs (`gc.interval_secs`, one hour by default). An upload
still in flight does not count.
