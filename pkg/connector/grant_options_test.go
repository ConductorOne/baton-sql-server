package connector

import (
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/stretchr/testify/require"
)

// A role held by a Windows group expands onto every member of that group,
// including members that reach it through nested groups, because that is how
// SQL Server itself evaluates Windows group logins. shallow-group-expansion
// restores the older behaviour of expanding onto direct members only.
func TestBuildBatonIDGrantOptionsGroupExpansion(t *testing.T) {
	tests := []struct {
		name                  string
		shallowGroupExpansion bool
	}{
		{name: "default includes nested group members", shallowGroupExpansion: false},
		{name: "shallow-group-expansion limits to direct members", shallowGroupExpansion: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			principalID := &v2.ResourceId{ResourceType: "group", Resource: "42"}

			opts, err := BuildBatonIDGrantOptions(principalID, "G", `EXAMPLE\SQL-Admins`, tt.shallowGroupExpansion)
			require.NoError(t, err)

			g := &v2.Grant{}
			for _, opt := range opts {
				require.NoError(t, opt(g))
			}
			annos := annotations.Annotations(g.GetAnnotations())

			expandable := &v2.GrantExpandable{}
			ok, err := annos.Pick(expandable)
			require.NoError(t, err)
			require.True(t, ok, "group grants must be expandable")
			require.Len(t, expandable.GetEntitlementIds(), 1)
			require.Equal(t, tt.shallowGroupExpansion, expandable.GetShallow())

			match := &v2.ExternalResourceMatch{}
			ok, err = annos.Pick(match)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, v2.ResourceType_TRAIT_GROUP, match.GetResourceType())
			require.Equal(t, `EXAMPLE\SQL-Admins`, match.GetValue())
		})
	}
}

func TestBuildBatonIDGrantOptionsUserIsNotExpandable(t *testing.T) {
	principalID := &v2.ResourceId{ResourceType: "user", Resource: "7"}

	opts, err := BuildBatonIDGrantOptions(principalID, "U", `EXAMPLE\olivia.bennett`, false)
	require.NoError(t, err)

	g := &v2.Grant{}
	for _, opt := range opts {
		require.NoError(t, opt(g))
	}
	annos := annotations.Annotations(g.GetAnnotations())

	ok, err := annos.Pick(&v2.GrantExpandable{})
	require.NoError(t, err)
	require.False(t, ok, "a user login has no members to expand")
}
