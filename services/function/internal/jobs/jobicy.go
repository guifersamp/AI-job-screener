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

const jobicySearchURL = "https://jobicy.com/api/jobs"
const jobicyDefaultGeo = "brazil"
const jobicyResultsPerTerm = 25
const jobicyRequestTimeout = 20 * time.Second

// JobicyCollector talks to Jobicy's public job search API. Unlike LinkedIn,
// the search response already contains the full job (title, company,
// description and apply URL), so no separate enrichment step is needed
// later in the worker.
type JobicyCollector struct {
	httpClient *http.Client
	logger     *slog.Logger
	apiKey     string
}

func NewJobicyCollector(logger *slog.Logger) *JobicyCollector {
	return &JobicyCollector{
		httpClient: &http.Client{Timeout: jobicyRequestTimeout},
		logger:     logger,
		apiKey:     strings.TrimSpace(os.Getenv("JOBICY_API_KEY")),
	}
}

func (c *JobicyCollector) Source() string {
	return SourceJobicy
}

func (c *JobicyCollector) Search(ctx context.Context, terms []string) ([]CapturedJob, error) {
	jobs := make([]CapturedJob, 0)
	seen := make(map[string]struct{})
	var errs []error

	for _, term := range terms {
		termJobs, err := c.fetchTermJobs(ctx, term)
		if err != nil {
			if ctx.Err() != nil {
				return jobs, ctx.Err()
			}

			c.logger.Error("jobicy term processing failed", "term", term, "error", err)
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

		c.logger.Info("jobicy term processing finished", "term", term, "jobs_found", len(termJobs))
	}

	if len(errs) > 0 {
		return jobs, fmt.Errorf("jobicy jobs request failed for some terms: %w", errors.Join(errs...))
	}

	return jobs, nil
}

func (c *JobicyCollector) fetchTermJobs(ctx context.Context, term string) ([]CapturedJob, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, buildJobicySearchURL(term), nil)
	if err != nil {
		return nil, fmt.Errorf("build jobicy request: %w", err)
	}
	request.Header.Set("User-Agent", browserUserAgent)
	if c.apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("request jobicy jobs for %q: %w", term, err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read jobicy response body for %q: %w", term, err)
	}

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("jobicy jobs request for %q returned status %d", term, response.StatusCode)
	}

	var payload jobicySearchResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode jobicy response for %q: %w", term, err)
	}

	jobs := make([]CapturedJob, 0, len(payload.Jobs))
	for _, job := range payload.Jobs {
		jobs = append(jobs, CapturedJob{
			Source:          SourceJobicy,
			ExternalID:      strconv.Itoa(job.ID),
			SearchTerm:      term,
			Title:           strings.TrimSpace(job.JobTitle),
			Company:         strings.TrimSpace(job.CompanyName),
			DescriptionHTML: job.JobDescription,
			ApplyURL:        job.URL,
		})
	}

	return jobs, nil
}

func buildJobicySearchURL(term string) string {
	query := url.Values{}
	query.Set("tag", term)
	query.Set("geo", jobicyDefaultGeo)
	query.Set("count", strconv.Itoa(jobicyResultsPerTerm))

	return jobicySearchURL + "?" + query.Encode()
}

type jobicySearchResponse struct {
	Jobs []jobicyJob `json:"jobs"`
}

type jobicyJob struct {
	ID             int    `json:"id"`
	URL            string `json:"url"`
	JobTitle       string `json:"jobTitle"`
	CompanyName    string `json:"companyName"`
	JobDescription string `json:"jobDescription"`
}
