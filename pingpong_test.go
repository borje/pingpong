package main

import (
	"math"
	"slices"
	"testing"
)

func TestGenerateSizes(t *testing.T) {
	cases := []struct {
		min, max, step int
		want           []int
	}{
		{1, 8, 0, []int{1, 2, 4, 8}},
		{1000, 1500, 0, []int{1000}},
		{3, 3, 0, []int{3}},
		{3, 13, 5, []int{3, 8, 13}},
		{1, 65535, math.MaxInt, []int{1}},
	}
	for _, c := range cases {
		if got := generateSizes(c.min, c.max, c.step); !slices.Equal(got, c.want) {
			t.Errorf("generateSizes(%d, %d, %d) = %v, want %v", c.min, c.max, c.step, got, c.want)
		}
	}
}
