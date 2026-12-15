package main

import (
	"github.com/conductorone/baton-sdk/pkg/field"
)

var (
	dsn = field.StringField("dsn",
		field.WithDescription("The connection string for connecting to SQL Server"),
		field.WithRequired(true),
		field.WithIsSecret(true))
	skipUnavailableDatabases = field.BoolField("skip-unavailable-databases",
		field.WithDescription("Skip databases that are unavailable (offline, restoring, etc)"))
	shallowGroupExpansion = field.BoolField("shallow-group-expansion",
		field.WithDescription("Only give a role held by a Windows group to that group's direct members. "+
			"By default, members of nested groups are included, matching how SQL Server evaluates Windows group logins"))
)

var cfg = field.Configuration{
	Fields: []field.SchemaField{dsn, skipUnavailableDatabases, shallowGroupExpansion},
}
