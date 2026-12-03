package multiresolver

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

func init() {
	resolver.Register(startupBuilder{})
}

type startupBuilder struct{}

func (startupBuilder) Scheme() string { return "startup-test" }

func (b startupBuilder) Build(target resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	group := cc.(*partialClientConn).parent
	if got := len(group.parts); got != 2 {
		return nil, fmt.Errorf("child can publish with %d of 2 child connections ready", got)
	}
	child := manual.NewBuilderWithScheme(b.Scheme())
	child.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: target.Endpoint()}}})
	return child.Build(target, cc, opts)
}

type startupClientConn struct {
	resolver.ClientConn
	state resolver.State
}

func (cc *startupClientConn) UpdateState(s resolver.State) error {
	cc.state = s
	return nil
}

func TestBuildPreparesChildrenBeforeFirstUpdate(t *testing.T) {
	cc := &startupClientConn{}
	target := ParseTarget("multi:///startup-test:///192.0.2.1:443,startup-test:///192.0.2.2:443")
	r, err := NewBuilder().Build(target, cc, resolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	addresses := []resolver.Address{{Addr: "192.0.2.1:443"}, {Addr: "192.0.2.2:443"}}
	if !reflect.DeepEqual(cc.state.Addresses, addresses) {
		t.Errorf("published addresses = %v, want %v", cc.state.Addresses, addresses)
	}
}

// delayedPublication holds the two-address snapshot just before the balancer
// applies it. The one-address snapshot represents withdrawal of the second child.
type delayedPublication struct {
	resolver.ClientConn
	started   chan struct{}
	release   chan struct{}
	published chan resolver.State
}

func (cc *delayedPublication) UpdateState(s resolver.State) error {
	if len(s.Addresses) == 2 {
		close(cc.started)
		<-cc.release
	}
	cc.published <- s
	return nil
}

func TestWithdrawalCannotBeOvertakenByAnOlderPublication(t *testing.T) {
	cc := &delayedPublication{
		started: make(chan struct{}), release: make(chan struct{}),
		published: make(chan resolver.State, 2),
	}
	group := partialClientConnGroup{cc: cc, parts: make([]partialClientConn, 2)}
	a, b := &group.parts[0], &group.parts[1]
	a.parent, b.parent = &group, &group
	b.state = resolver.State{Addresses: []resolver.Address{{Addr: "192.0.2.2:443"}}}
	keep := resolver.State{Addresses: []resolver.Address{{Addr: "192.0.2.1:443"}}}

	go a.UpdateState(keep)
	<-cc.started
	withdrawn := make(chan struct{})
	go func() {
		b.UpdateState(resolver.State{})
		close(withdrawn)
	}()
	select {
	case <-withdrawn: // Broken implementation: removal reached the balancer first.
	case <-time.After(50 * time.Millisecond): // Serialized publication waits for release.
	}
	close(cc.release)
	<-withdrawn
	<-cc.published
	last := <-cc.published
	if !reflect.DeepEqual(last.Addresses, keep.Addresses) {
		t.Fatalf("final addresses = %v, withdrawn address returned; want %v", last.Addresses, keep.Addresses)
	}
}
