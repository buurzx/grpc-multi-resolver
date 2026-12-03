// Package multiresolver provides a multi-target gRPC resolver without global registration.
package multiresolver

import (
	"fmt"
	"strings"
	"sync"

	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/serviceconfig"
)

// NewBuilder returns a stateless multi builder for grpc.WithResolvers.
func NewBuilder() resolver.Builder {
	return builder{}
}

type builder struct {
}

func (builder) Scheme() string {
	return "multi"
}

func (builder) Build(target resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	targets := strings.Split(target.Endpoint(), ",")
	pccg := &partialClientConnGroup{
		cc:    cc,
		parts: make([]partialClientConn, len(targets)),
	}
	// A child may publish state as soon as its Build starts.
	for i := range pccg.parts {
		pccg.parts[i].parent = pccg
	}
	mr := multiResolver{children: make([]resolver.Resolver, 0, len(targets))}
	for i, t := range targets {
		parsedTarget := ParseTarget(t)
		resolverBuilder := resolver.Get(parsedTarget.URL.Scheme)
		if resolverBuilder == nil {
			parsedTarget = ParseTarget(resolver.GetDefaultScheme() + ":///" + t)
			resolverBuilder = resolver.Get(parsedTarget.URL.Scheme)
			if resolverBuilder == nil {
				return nil, fmt.Errorf("could not get resolver for default scheme: %q", parsedTarget.URL.Scheme)
			}
		}
		resolver, err := resolverBuilder.Build(parsedTarget, &pccg.parts[i], opts)
		if err != nil {
			mr.Close()
			return nil, err
		}
		mr.children = append(mr.children, resolver)
	}
	return mr, nil
}

type partialClientConnGroup struct {
	// Serialize child state changes and their publication, so an older snapshot
	// cannot reach the balancer after a newer one.
	mu    sync.Mutex
	cc    resolver.ClientConn
	parts []partialClientConn
}

// publishLocked sends the aggregate while the caller still holds mu.
func (pccg *partialClientConnGroup) publishLocked() {
	s := resolver.State{}
	s.ServiceConfig = pccg.parts[0].state.ServiceConfig
	s.Attributes = pccg.parts[0].state.Attributes
	for i := range pccg.parts {
		p := &pccg.parts[i]
		s.Addresses = append(s.Addresses, p.state.Addresses...)
	}
	pccg.cc.UpdateState(s)
}

type partialClientConn struct {
	parent *partialClientConnGroup
	state  resolver.State
}

// UpdateState updates the state of the ClientConn appropriately.
func (cc *partialClientConn) UpdateState(s resolver.State) error {
	cc.parent.mu.Lock()
	defer cc.parent.mu.Unlock()

	cc.state = s
	cc.parent.publishLocked()
	return nil
}

// ReportError notifies the ClientConn that the Resolver encountered an
// error.  The ClientConn will notify the load balancer and begin calling
// ResolveNow on the Resolver with exponential backoff.
func (cc *partialClientConn) ReportError(err error) {
	cc.parent.cc.ReportError(err)
}

// NewAddress is called by resolver to notify ClientConn a new list
// of resolved addresses.
// The address list should be the complete list of resolved addresses.
//
// Deprecated: Use UpdateState instead.
func (cc *partialClientConn) NewAddress(addresses []resolver.Address) {
	cc.parent.mu.Lock()
	defer cc.parent.mu.Unlock()

	cc.state.Addresses = addresses
	cc.parent.publishLocked()
}

// NewServiceConfig is called by resolver to notify ClientConn a new
// service config. The service config should be provided as a json string.
//
// Deprecated: Use UpdateState instead.
func (cc *partialClientConn) NewServiceConfig(serviceConfig string) {
	config := cc.ParseServiceConfig(serviceConfig)
	cc.parent.mu.Lock()
	defer cc.parent.mu.Unlock()

	cc.state.ServiceConfig = config
	cc.parent.publishLocked()
}

// ParseServiceConfig parses the provided service config and returns an
// object that provides the parsed config.
func (cc *partialClientConn) ParseServiceConfig(serviceConfigJSON string) *serviceconfig.ParseResult {
	return cc.parent.cc.ParseServiceConfig(serviceConfigJSON)
}

type multiResolver struct {
	children []resolver.Resolver
}

// ResolveNow will be called by gRPC to try to resolve the target name
// again. It's just a hint, resolver can ignore this if it's not necessary.
//
// It could be called multiple times concurrently.
func (m multiResolver) ResolveNow(opts resolver.ResolveNowOptions) {
	for _, r := range m.children {
		r.ResolveNow(opts)
	}
}

// Close closes the resolver.
func (m multiResolver) Close() {
	for _, r := range m.children {
		r.Close()
	}
}
