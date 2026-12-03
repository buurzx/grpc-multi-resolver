# grpc-multi-resolver

Package multiresolver allows you to Dial to multiple hosts/IPs as a single ClientConn.

For a single channel, import `github.com/buurzx/grpc-multi-resolver/multiresolver` and pass `grpc.WithResolvers(multiresolver.NewBuilder())`. This does not register or replace a global resolver.

To opt into process-wide registration instead:

```go
import _ "github.com/buurzx/grpc-multi-resolver"
```

and then you can use it with grpc.Dial():

```go
grpc.Dial("multi:///127.0.0.1:1234,dns://example.org:1234")
```

Note the triple slash at the beginning.

Child resolvers can publish independently during startup. An initial update may therefore contain addresses from only some targets.

Note: The ServiceConfig and Attributes from the first target are used, the rest are ignored.
