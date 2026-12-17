package jobs

import "context"

// Source identifiers persisted in the "fonte" column. Keep these in sync
// with the constants of the same name in services/worker/internal/jobs.
// new COLLECTOR added
const (
	SourceLinkedIn = "linkedin"
	SourceJobicy   = "jobicy"
	SourceFreehire = "freehire"
)

// CapturedJob is the normalized shape every collector must produce,
// regardless of how differently each source's API answers.
//
// Not every source knows the same things at capture time: LinkedIn's
// search only returns IDs, so Title/Company/DescriptionHTML/ApplyURL stay
// empty here and are filled in later by the worker's enrichment fetch.
// Jobicy's search already returns the full job, so a collector for it
// fills everything up front and the worker skips enrichment entirely.
type CapturedJob struct {
	Source          string
	ExternalID      string
	SearchTerm      string
	Title           string
	Company         string
	DescriptionHTML string
	ApplyURL        string
}

// Collector captures jobs for a set of search terms from a single source.
// Adding a new job source means implementing this interface and
// registering it in Service's collector list — nothing else in the
// capture pipeline (persistence, dedupe) needs to change.
type Collector interface {
	Source() string
	Search(ctx context.Context, terms []string) ([]CapturedJob, error)
}
