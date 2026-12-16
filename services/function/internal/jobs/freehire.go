package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const freehireSearchURL = "https://freehire.me/api/v1/jobs/search"
const freehireRegion = "latam"
const freehireWorkMode = "remote"
const freehireResultsPerTerm = 25
const freehireRequestTimeout = 20 * time.Second

// FreehireCollector talks to freehire.me's public job search API. Like
// Jobicy, the search response already contains the full job (title,
// company, description and apply URL), so no separate enrichment step is
// needed later in the worker.
//
// The free tier never returns the employer's original link: apply_url is
// always a freehire-hosted redirect (it 302s to the real posting). Only a
// paid "api"/"api_data" plan unlocks the original url/source_url fields.
type FreehireCollector struct {
	httpClient *http.Client
	logger     *slog.Logger
	apiKey     string
}

func NewFreehireCollector(logger *slog.Logger) *FreehireCollector {
	return &FreehireCollector{
		httpClient: &http.Client{Timeout: freehireRequestTimeout},
		logger:     logger,
		apiKey:     strings.TrimSpace(os.Getenv("FREEHIRE_API_KEY")),
	}
}

func (c *FreehireCollector) Source() string {
	return SourceFreehire
}

func (c *FreehireCollector) Search(ctx context.Context, terms []string) ([]CapturedJob, error) {
	jobs := make([]CapturedJob, 0)
	seen := make(map[string]struct{})
	var errs []error

	for _, term := range terms {
		termJobs, err := c.fetchTermJobs(ctx, term)
		if err != nil {
			if ctx.Err() != nil {
				return jobs, ctx.Err()
			}

			c.logger.Error("freehire term processing failed", "term", term, "error", err)
			errs = append(errs, err)
			continue
		}

		for _, job := range termJobs {
			if _, exists := seen[job.ExternalID]; exists {
				continue
			}

			seen[job.ExternalID] = struct{}{}
			jobs = append(jobs, job)
		}

		c.logger.Info("freehire term processing finished", "term", term, "jobs_found", len(termJobs))
	}

	if len(errs) > 0 {
		return jobs, fmt.Errorf("freehire jobs request failed for some terms: %w", errors.Join(errs...))
	}

	return jobs, nil
}

func (c *FreehireCollector) fetchTermJobs(ctx context.Context, term string) ([]CapturedJob, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, buildFreehireSearchURL(term), nil)
	if err != nil {
		return nil, fmt.Errorf("build freehire request: %w", err)
	}
	request.Header.Set("User-Agent", browserUserAgent)
	if c.apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("request freehire jobs for %q: %w", term, err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read freehire response body for %q: %w", term, err)
	}

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("freehire jobs request for %q returned status %d", term, response.StatusCode)
	}

	var payload freehireSearchResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode freehire response for %q: %w", term, err)
	}

	jobs := make([]CapturedJob, 0, len(payload.Data))
	for _, job := range payload.Data {
		if job.ExternalID == "" {
			continue
		}

		jobs = append(jobs, CapturedJob{
			Source:          SourceFreehire,
			ExternalID:      job.ExternalID,
			SearchTerm:      term,
			Title:           strings.TrimSpace(job.Title),
			Company:         strings.TrimSpace(job.Company),
			DescriptionHTML: job.Description,
			ApplyURL:        job.ApplyURL,
		})
	}

	return jobs, nil
}

func buildFreehireSearchURL(term string) string {
	query := url.Values{}
	query.Set("q", term)
	query.Set("regions", freehireRegion)
	query.Set("work_mode", freehireWorkMode)
	query.Set("limit", strconv.Itoa(freehireResultsPerTerm))

	return freehireSearchURL + "?" + query.Encode()
}

type freehireSearchResponse struct {
	Data []freehireJob `json:"data"`
}

type freehireJob struct {
	ExternalID  string `json:"external_id"`
	Title       string `json:"title"`
	Company     string `json:"company"`
	Description string `json:"description"`
	ApplyURL    string `json:"apply_url"`
}
