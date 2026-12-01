// Hand-written queries and non-column fields for Job, beside the generated
// ORM (job_orm_gen.go). Ranger's own queries live in internal/store; this
// file holds only JobExtra, which the generated Job embeds.
package db

// JobExtra carries fields on Job that are NOT columns — computed
// values, transient state, anything derived rather than stored. Job embeds
// JobExtra (job_orm_gen.go), so a field added here is a field on every Job
// value.
//
// Every field MUST carry the `bun:"-"` tag. Bun otherwise treats an
// embedded struct's fields as columns of the parent table and tries to
// persist them — `bun:"-"` is Bun's own idiom for a field it must never
// bind or scan.
type JobExtra struct {
}
