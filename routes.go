package main

import (
	"errors"
	"flag"
	"regexp"
	"strings"
)

const defaultAppPrefix = "/app"

var routeSegment = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

type controlRoutes struct {
	prefix, poll, result, stream string
}

func defaultControlRoutes() controlRoutes {
	return controlRoutes{prefix: "/_soorakh", poll: "poll", result: "result", stream: "stream"}
}

func (r *controlRoutes) registerFlags(flags *flag.FlagSet) {
	flags.StringVar(&r.prefix, "control-prefix", r.prefix, "agent–relay path prefix")
	flags.StringVar(&r.poll, "poll-endpoint", r.poll, "poll endpoint name")
	flags.StringVar(&r.result, "result-endpoint", r.result, "result endpoint name")
	flags.StringVar(&r.stream, "stream-endpoint", r.stream, "stream endpoint name")
}

func validRoutePrefix(prefix string) bool {
	path, ok := strings.CutPrefix(prefix, "/")
	if !ok {
		return false
	}
	for _, segment := range strings.Split(path, "/") {
		if !routeSegment.MatchString(segment) {
			return false
		}
	}
	return true
}

func (r controlRoutes) validate() error {
	if !validRoutePrefix(r.prefix) {
		return errors.New("--control-prefix must be an absolute path of URL-safe segments without a trailing slash")
	}
	if !routeSegment.MatchString(r.poll) || !routeSegment.MatchString(r.result) || !routeSegment.MatchString(r.stream) ||
		r.poll == r.result || r.poll == r.stream || r.result == r.stream {
		return errors.New("--poll-endpoint, --result-endpoint and --stream-endpoint must be distinct URL-safe path segments")
	}
	return nil
}

func validateAppPrefix(app, control string) error {
	if !validRoutePrefix(app) {
		return errors.New("--app-prefix must be an absolute path of URL-safe segments without a trailing slash")
	}
	if app == control || strings.HasPrefix(app, control+"/") || strings.HasPrefix(control, app+"/") {
		return errors.New("--app-prefix and --control-prefix must not overlap")
	}
	return nil
}

func (r controlRoutes) pollPath() string     { return r.prefix + "/" + r.poll }
func (r controlRoutes) resultPrefix() string { return r.prefix + "/" + r.result + "/" }
func (r controlRoutes) streamPrefix() string { return r.prefix + "/" + r.stream + "/" }
