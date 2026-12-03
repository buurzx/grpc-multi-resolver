// Package multiresolver registers the multi resolver globally.
// For per-channel use, import the multiresolver subpackage instead.
package multiresolver

import (
	_ "github.com/Jille/grpc-multi-resolver" // Register the original before replacing it.
	"github.com/buurzx/grpc-multi-resolver/multiresolver"
	"google.golang.org/grpc/resolver"
)

func init() {
	resolver.Register(multiresolver.NewBuilder())
}

// ParseTarget parses target into a resolver.Target URL.
func ParseTarget(target string) resolver.Target {
	return multiresolver.ParseTarget(target)
}
