package arp

import "regexp"

func compilePattern(p string) (*regexp.Regexp, error) { return regexp.Compile(p) }
