// Copyright 2026 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package parser

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLimitKWithoutExperimentalFunctions(t *testing.T) {
	enabled := EnableExperimentalFunctions
	EnableExperimentalFunctions = false
	t.Cleanup(func() { EnableExperimentalFunctions = enabled })

	for input, out := range map[string]string{
		`limitk(2, m)`:                  `limitk(2, m)`,
		`limitk by (job) (1, m)`:        `limitk by (job) (1, m)`,
		`limitk(1, m) without (job)`:    `limitk without (job) (1, m)`,
		`sum(limitk(1, m{limitk="x"}))`: `sum(limitk(1, m{limitk="x"}))`,
		// limitk is a keyword only before a parenthesis.
		`limitk + 1`: `limitk + 1`,
	} {
		expr, err := ParseExpr(input)
		require.NoError(t, err, input)
		require.Equal(t, out, expr.String(), input)
	}

	_, err := ParseExpr(`limit_ratio(0.5, m)`)
	require.ErrorContains(t, err, "limit_ratio() is experimental")
	_, err = ParseExpr(`limitk("2", m)`)
	require.ErrorContains(t, err, "expected type scalar in aggregation parameter")
}
