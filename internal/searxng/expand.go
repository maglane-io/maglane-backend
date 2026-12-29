package searxng

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"maglane/internal/config"
	"maglane/internal/support"
)

const (
	defaultGitHubAPIBase    = "https://api.github.com"
	defaultGitHubRawBase    = "https://raw.githubusercontent.com"
	defaultGistRawBase      = "https://gist.githubusercontent.com"
	defaultGitLabAPIBase    = "https://gitlab.com/api/v4"
	defaultGitLabWebBase    = "https://gitlab.com"
	defaultExpandTimeout    = 10 * time.Second
	defaultMaxFilesPerRepo  = 8
	maxExpandAPIBytes       = 2 << 20 // 2 MiB for repo tree JSON
	maxExpandREADMEBytes    = 512 << 10
	maxExpandedFileBytes    = 16 << 20 // skip massive non-list blobs
	defaultRateLimitBackoff = 15 * time.Minute
	maxRateLimitBackoff     = time.Hour
)

var (
	errRateLimited = errors.New("searxng: upstream API rate limited")
	readmeURLRe    = regexp.MustCompile(`https?://[^\s<>"'\)\]` + "`" + `]+`)
)

type ExpandTargetKind string

const (
	ExpandTargetGitHubRepo ExpandTargetKind = "github_repo"
	ExpandTargetGitHubTree ExpandTargetKind = "github_tree"
	ExpandTargetGitHubGist ExpandTargetKind = "github_gist"
	ExpandTargetGitLabRepo ExpandTargetKind = "gitlab_repo"
	ExpandTargetGitLabTree ExpandTargetKind = "gitlab_tree"
)

// ExpandTarget identifies a repository, directory, or Gist container that can
// be expanded into direct raw proxy-list file URLs.
type ExpandTarget struct {
	Kind         ExpandTargetKind
	CanonicalURL string
	Owner        string
	Repo         string
	ProjectPath  string
	GistID       string
	Ref          string
	Subdir       string
	GitHubToken  string
}

type ExpandResult struct {
	URLs      []string
	Transient bool
}

type CandidateExpander interface {
	Expand(ctx context.Context, target ExpandTarget) (ExpandResult, error)
}

// ParseExpandableURL recognizes GitHub repository roots, GitHub /tree/ folders,
// GitHub Gist viewer pages, GitLab repository roots, and GitLab /-/tree/
// folders that should be expanded into raw proxy-list endpoints before
// subscription.
func ParseExpandableURL(raw string) (ExpandTarget, bool) {
	parsed, host, ok := parseCanonicalHTTPURL(raw)
	if !ok {
		return ExpandTarget{}, false
	}
	if _, err := support.ValidatePublicOutboundHTTPLiteral(parsed.String()); err != nil {
		return ExpandTarget{}, false
	}
	if config.IsWebsiteBlocked(parsed.String()) {
		return ExpandTarget{}, false
	}

	segments := splitNonEmptyPath(parsed.Path)
	switch host {
	case "github.com", "www.github.com":
		if len(segments) < 2 || isReservedGitHubRoot(segments[0]) {
			return ExpandTarget{}, false
		}
		owner, repo := segments[0], strings.TrimSuffix(segments[1], ".git")
		if owner == "" || repo == "" {
			return ExpandTarget{}, false
		}
		if len(segments) == 2 {
			return ExpandTarget{
				Kind:         ExpandTargetGitHubRepo,
				CanonicalURL: "https://github.com/" + owner + "/" + repo,
				Owner:        owner,
				Repo:         repo,
			}, true
		}
		if strings.EqualFold(segments[2], "tree") && len(segments) >= 4 {
			ref := segments[3]
			subdir := strings.Join(segments[4:], "/")
			canonical := "https://github.com/" + owner + "/" + repo + "/tree/" + ref
			if subdir != "" {
				canonical += "/" + subdir
			}
			return ExpandTarget{
				Kind:         ExpandTargetGitHubTree,
				CanonicalURL: canonical,
				Owner:        owner,
				Repo:         repo,
				Ref:          ref,
				Subdir:       subdir,
			}, true
		}
	case "gist.github.com", "www.gist.github.com":
		if len(segments) >= 2 && !isReservedGitHubRoot(segments[0]) && isGistID(segments[1]) {
			if len(segments) == 2 || (len(segments) == 3 && isCommitHash(segments[2])) {
				owner, gistID := segments[0], segments[1]
				return ExpandTarget{
					Kind:         ExpandTargetGitHubGist,
					CanonicalURL: "https://gist.github.com/" + owner + "/" + gistID,
					Owner:        owner,
					GistID:       gistID,
				}, true
			}
		}
	case "gitlab.com", "www.gitlab.com":
		if len(segments) < 2 || isReservedGitLabRoot(segments[0]) {
			return ExpandTarget{}, false
		}
		if idx := strings.Index(parsed.Path, "/-/tree/"); idx > 0 {
			projectPath := strings.Trim(parsed.Path[:idx], "/")
			treeParts := splitNonEmptyPath(parsed.Path[idx+len("/-/tree/"):])
			if projectPath == "" || len(treeParts) == 0 {
				return ExpandTarget{}, false
			}
			ref := treeParts[0]
			subdir := strings.Join(treeParts[1:], "/")
			canonical := "https://gitlab.com/" + projectPath + "/-/tree/" + ref
			if subdir != "" {
				canonical += "/" + subdir
			}
			return ExpandTarget{
				Kind:         ExpandTargetGitLabTree,
				CanonicalURL: canonical,
				ProjectPath:  projectPath,
				Ref:          ref,
				Subdir:       subdir,
			}, true
		}
		if !strings.Contains(parsed.Path, "/-/") && !strings.Contains(parsed.Path, "/raw/") && !hasDisallowedExtension(parsed.Path) && !hasRawListExtension(parsed.Path) {
			projectPath := strings.TrimSuffix(strings.Join(segments, "/"), ".git")
			if projectPath != "" {
				return ExpandTarget{
					Kind:         ExpandTargetGitLabRepo,
					CanonicalURL: "https://gitlab.com/" + projectPath,
					ProjectPath:  projectPath,
				}, true
			}
		}
	}
	return ExpandTarget{}, false
}

type RepoExpanderOptions struct {
	HTTPClient      *http.Client
	GitHubAPIBase   string
	GitHubRawBase   string
	GistRawBase     string
	GitLabAPIBase   string
	GitLabWebBase   string
	GitHubToken     string
	Timeout         time.Duration
	MaxFilesPerRepo int
	Now             func() time.Time
}

// RepoExpander resolves GitHub repos/folders, GitHub Gists, and GitLab
// repos/folders into ranked raw proxy-list file URLs over strict-public HTTP.
type RepoExpander struct {
	httpClient      *http.Client
	validateURL     func(ctx context.Context, raw string) error
	githubAPIBase   string
	githubAPIHost   string
	githubRawBase   string
	gistRawBase     string
	gitlabAPIBase   string
	gitlabWebBase   string
	githubToken     string
	timeout         time.Duration
	maxFilesPerRepo int
	now             func() time.Time

	mu                     sync.Mutex
	githubRateLimitedUntil time.Time
	githubRateLimitedToken string
}

func NewRepoExpander(opts ...RepoExpanderOptions) *RepoExpander {
	var opt RepoExpanderOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	githubAPIBase := strings.TrimRight(strings.TrimSpace(opt.GitHubAPIBase), "/")
	if githubAPIBase == "" {
		githubAPIBase = defaultGitHubAPIBase
	}
	githubRawBase := strings.TrimRight(strings.TrimSpace(opt.GitHubRawBase), "/")
	if githubRawBase == "" {
		githubRawBase = defaultGitHubRawBase
	}
	gistRawBase := strings.TrimRight(strings.TrimSpace(opt.GistRawBase), "/")
	if gistRawBase == "" {
		gistRawBase = defaultGistRawBase
	}
	gitlabAPIBase := strings.TrimRight(strings.TrimSpace(opt.GitLabAPIBase), "/")
	if gitlabAPIBase == "" {
		gitlabAPIBase = defaultGitLabAPIBase
	}
	gitlabWebBase := strings.TrimRight(strings.TrimSpace(opt.GitLabWebBase), "/")
	if gitlabWebBase == "" {
		gitlabWebBase = defaultGitLabWebBase
	}
	timeout := opt.Timeout
	if timeout <= 0 {
		timeout = defaultExpandTimeout
	}
	maxFiles := opt.MaxFilesPerRepo
	if maxFiles <= 0 {
		maxFiles = defaultMaxFilesPerRepo
	}
	nowFn := opt.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	token := strings.TrimSpace(opt.GitHubToken)
	if token == "" {
		token = strings.TrimSpace(os.Getenv("SEARXNG_GITHUB_TOKEN"))
	}
	if token == "" {
		token = strings.TrimSpace(os.Getenv("GITHUB_TOKEN"))
	}
	var apiHost string
	if parsed, err := url.Parse(githubAPIBase); err == nil {
		apiHost = strings.ToLower(parsed.Hostname())
	}

	return &RepoExpander{
		httpClient:      opt.HTTPClient,
		validateURL:     strictPublicValidateURL,
		githubAPIBase:   githubAPIBase,
		githubAPIHost:   apiHost,
		githubRawBase:   githubRawBase,
		gistRawBase:     gistRawBase,
		gitlabAPIBase:   gitlabAPIBase,
		gitlabWebBase:   gitlabWebBase,
		githubToken:     token,
		timeout:         timeout,
		maxFilesPerRepo: maxFiles,
		now:             nowFn,
	}
}

func strictPublicValidateURL(ctx context.Context, raw string) error {
	_, err := support.ValidatePublicOutboundHTTPURLContext(ctx, raw)
	return err
}

func (e *RepoExpander) Expand(ctx context.Context, target ExpandTarget) (ExpandResult, error) {
	if e == nil {
		return ExpandResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	switch target.Kind {
	case ExpandTargetGitHubRepo, ExpandTargetGitHubTree:
		return e.expandGitHub(ctx, target)
	case ExpandTargetGitHubGist:
		return e.expandGitHubGist(ctx, target)
	case ExpandTargetGitLabRepo, ExpandTargetGitLabTree:
		return e.expandGitLab(ctx, target)
	default:
		return ExpandResult{}, nil
	}
}

type githubContentEntry struct {
	Name        string `json:"name"`
	Path        string `json:"path"`
	Type        string `json:"type"`
	Size        int64  `json:"size"`
	URL         string `json:"url"`
	DownloadURL string `json:"download_url"`
	HTMLURL     string `json:"html_url"`
}

type githubTreeResponse struct {
	Tree []struct {
		Path string `json:"path"`
		Type string `json:"type"`
		Size int64  `json:"size"`
	} `json:"tree"`
}

func (e *RepoExpander) effectiveGitHubToken(target ExpandTarget) string {
	if token := strings.TrimSpace(target.GitHubToken); token != "" {
		return token
	}
	return e.githubToken
}

func (e *RepoExpander) expandGitHub(ctx context.Context, target ExpandTarget) (ExpandResult, error) {
	token := e.effectiveGitHubToken(target)
	rateLimited := e.isGitHubRateLimited(token)
	if !rateLimited {
		urls, transient, err := e.expandGitHubViaAPI(ctx, target, token)
		if err == nil {
			return ExpandResult{URLs: urls, Transient: transient}, nil
		}
		if errors.Is(err, errRateLimited) {
			rateLimited = true
		} else if transient {
			return ExpandResult{Transient: true}, err
		} else {
			return ExpandResult{}, err
		}
	}

	// API is rate-limited: fall back to raw README link extraction without
	// consuming api.github.com quota.
	urls := e.expandGitHubFromREADME(ctx, target)
	if len(urls) > 0 {
		return ExpandResult{URLs: urls}, nil
	}
	return ExpandResult{Transient: rateLimited}, nil
}

func (e *RepoExpander) expandGitHubViaAPI(ctx context.Context, target ExpandTarget, githubToken string) ([]string, bool, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/contents", e.githubAPIBase, url.PathEscape(target.Owner), url.PathEscape(target.Repo))
	if target.Subdir != "" {
		endpoint += "/" + escapeURLPath(target.Subdir)
	}
	if target.Ref != "" {
		endpoint += "?ref=" + url.QueryEscape(target.Ref)
	}

	body, status, headers, err := e.doGET(ctx, endpoint, true, githubToken, maxExpandAPIBytes)
	if err != nil {
		return nil, true, err
	}
	if e.handleGitHubRateLimit(githubToken, status, headers, body) {
		return nil, true, errRateLimited
	}
	if status == http.StatusNotFound || status == http.StatusGone || status == http.StatusUnavailableForLegalReasons {
		return nil, false, nil
	}
	if status >= 500 {
		return nil, true, fmt.Errorf("github contents API HTTP %d", status)
	}
	if status < 200 || status >= 300 {
		return nil, false, fmt.Errorf("github contents API HTTP %d", status)
	}

	var entries []githubContentEntry
	if err := json.Unmarshal(body, &entries); err != nil {
		// If /contents/{path} pointed at a single file instead of a directory,
		// GitHub returns a single JSON object.
		var single githubContentEntry
		if errSingle := json.Unmarshal(body, &single); errSingle == nil && single.Type == "file" && single.DownloadURL != "" {
			if _, ok := rankRepoFile(single.Path, ""); ok && single.Size > 0 && single.Size <= maxExpandedFileBytes {
				return []string{single.DownloadURL}, false, nil
			}
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("decode github contents: %w", err)
	}

	ref := target.Ref
	var ranked []rankedRepoCandidate
	seenPaths := make(map[string]struct{}, len(entries))
	hasPromisingDir := false
	hasSearchableDir := false
	tier1Count := 0

	for _, entry := range entries {
		if ref == "" {
			ref = detectGitHubBranch(target.Owner, target.Repo, entry.URL, entry.DownloadURL, entry.HTMLURL)
		}
		switch entry.Type {
		case "dir":
			if !isSkippedRepoDir(entry.Name) {
				hasSearchableDir = true
				if isPromisingProxyDir(entry.Name) {
					hasPromisingDir = true
				}
			}
		case "file":
			if entry.Size <= 0 || entry.Size > maxExpandedFileBytes {
				continue
			}
			score, ok := rankRepoFile(entry.Path, target.Subdir)
			if !ok {
				continue
			}
			rawURL := strings.TrimSpace(entry.DownloadURL)
			if rawURL == "" && ref != "" {
				rawURL = e.githubRawURL(target.Owner, target.Repo, ref, entry.Path)
			}
			if rawURL == "" {
				continue
			}
			seenPaths[entry.Path] = struct{}{}
			if score == 1 {
				tier1Count++
			}
			ranked = append(ranked, rankedRepoCandidate{
				path:  entry.Path,
				url:   rawURL,
				score: score,
				depth: pathDepth(relativeToSubdir(entry.Path, target.Subdir)),
			})
		}
	}

	// Descend via a single recursive tree call when the folder contains
	// proxy subdirectories (e.g. proxies/, protocols/) or searchable
	// subdirectories with no candidate files at this level yet.
	if ref != "" && (hasPromisingDir || (hasSearchableDir && len(ranked) == 0)) && tier1Count < e.maxFilesPerRepo {
		treeURL := fmt.Sprintf("%s/repos/%s/%s/git/trees/%s?recursive=1",
			e.githubAPIBase,
			url.PathEscape(target.Owner),
			url.PathEscape(target.Repo),
			escapeURLPath(ref),
		)
		treeBody, treeStatus, treeHeaders, treeErr := e.doGET(ctx, treeURL, true, githubToken, maxExpandAPIBytes)
		if treeErr == nil {
			if e.handleGitHubRateLimit(githubToken, treeStatus, treeHeaders, treeBody) {
				if len(ranked) == 0 {
					return nil, true, errRateLimited
				}
			} else if treeStatus >= 200 && treeStatus < 300 {
				var tree githubTreeResponse
				if json.Unmarshal(treeBody, &tree) == nil {
					prefix := strings.Trim(target.Subdir, "/")
					for _, item := range tree.Tree {
						if item.Type != "blob" || item.Size <= 0 || item.Size > maxExpandedFileBytes {
							continue
						}
						if prefix != "" && !strings.HasPrefix(item.Path, prefix+"/") {
							continue
						}
						if _, dup := seenPaths[item.Path]; dup {
							continue
						}
						score, ok := rankRepoFile(item.Path, target.Subdir)
						if !ok {
							continue
						}
						seenPaths[item.Path] = struct{}{}
						ranked = append(ranked, rankedRepoCandidate{
							path:  item.Path,
							url:   e.githubRawURL(target.Owner, target.Repo, ref, item.Path),
							score: score,
							depth: pathDepth(relativeToSubdir(item.Path, target.Subdir)),
						})
					}
				}
			}
		}
	}

	return selectTopCandidates(ranked, e.maxFilesPerRepo), false, nil
}

func (e *RepoExpander) expandGitHubFromREADME(ctx context.Context, target ExpandTarget) []string {
	branches := []string{"main", "master"}
	if target.Ref != "" {
		branches = []string{target.Ref}
	}
	var body []byte
	for _, branch := range branches {
		readmeURL := e.githubRawURL(target.Owner, target.Repo, branch, "README.md")
		data, status, _, err := e.doGET(ctx, readmeURL, false, "", maxExpandREADMEBytes)
		if err == nil && status >= 200 && status < 300 && len(data) > 0 {
			body = data
			break
		}
	}
	if len(body) == 0 {
		return nil
	}

	ownerLower := strings.ToLower(target.Owner)
	repoLower := strings.ToLower(target.Repo)
	rawBaseParsed, _ := url.Parse(e.githubRawBase)
	rawBaseHost := ""
	if rawBaseParsed != nil {
		rawBaseHost = strings.ToLower(rawBaseParsed.Hostname())
	}

	matches := readmeURLRe.FindAllString(string(body), 200)
	var ranked []rankedRepoCandidate
	seen := make(map[string]struct{}, len(matches))

	for _, rawMatch := range matches {
		cleaned := strings.TrimRight(rawMatch, ".,;:!?")
		normalized, ok := NormalizeCandidateURL(cleaned)
		if !ok {
			continue
		}
		parsed, err := url.Parse(normalized)
		if err != nil {
			continue
		}
		host := strings.ToLower(parsed.Hostname())
		if host != "raw.githubusercontent.com" && (rawBaseHost == "" || host != rawBaseHost) {
			continue
		}
		segs := splitNonEmptyPath(parsed.Path)
		// /{owner}/{repo}/{ref}/{file...}
		if len(segs) < 4 || strings.ToLower(segs[0]) != ownerLower || strings.ToLower(segs[1]) != repoLower {
			continue
		}
		filePath := strings.Join(segs[3:], "/")
		if target.Subdir != "" && !strings.HasPrefix(filePath, strings.Trim(target.Subdir, "/")+"/") {
			continue
		}
		score, ok := rankRepoFile(filePath, target.Subdir)
		if !ok {
			continue
		}
		if _, dup := seen[normalized]; dup {
			continue
		}
		seen[normalized] = struct{}{}
		ranked = append(ranked, rankedRepoCandidate{
			path:  filePath,
			url:   normalized,
			score: score,
			depth: pathDepth(relativeToSubdir(filePath, target.Subdir)),
		})
	}
	return selectTopCandidates(ranked, e.maxFilesPerRepo)
}

func (e *RepoExpander) expandGitHubGist(ctx context.Context, target ExpandTarget) (ExpandResult, error) {
	token := e.effectiveGitHubToken(target)
	fallbackURL := fmt.Sprintf("%s/%s/%s/raw", e.gistRawBase, url.PathEscape(target.Owner), url.PathEscape(target.GistID))
	if e.isGitHubRateLimited(token) {
		return ExpandResult{URLs: []string{fallbackURL}}, nil
	}

	endpoint := fmt.Sprintf("%s/gists/%s", e.githubAPIBase, url.PathEscape(target.GistID))
	body, status, headers, err := e.doGET(ctx, endpoint, true, token, maxExpandAPIBytes)
	if err != nil {
		return ExpandResult{URLs: []string{fallbackURL}}, nil
	}
	if e.handleGitHubRateLimit(token, status, headers, body) {
		return ExpandResult{URLs: []string{fallbackURL}}, nil
	}
	if status == http.StatusNotFound || status == http.StatusGone {
		return ExpandResult{}, nil
	}
	if status < 200 || status >= 300 {
		return ExpandResult{URLs: []string{fallbackURL}}, nil
	}

	var gist struct {
		Owner struct {
			Login string `json:"login"`
		} `json:"owner"`
		Files map[string]struct {
			Filename string `json:"filename"`
			Size     int64  `json:"size"`
		} `json:"files"`
	}
	if err := json.Unmarshal(body, &gist); err != nil {
		return ExpandResult{URLs: []string{fallbackURL}}, nil
	}
	owner := target.Owner
	if strings.TrimSpace(gist.Owner.Login) != "" {
		owner = strings.TrimSpace(gist.Owner.Login)
	}
	if len(gist.Files) == 0 {
		return ExpandResult{}, nil
	}
	if len(gist.Files) == 1 {
		for _, f := range gist.Files {
			if f.Size <= 0 || f.Size > maxExpandedFileBytes || !isAllowedGistFilename(f.Filename) {
				return ExpandResult{}, nil
			}
			return ExpandResult{URLs: []string{fmt.Sprintf("%s/%s/%s/raw", e.gistRawBase, url.PathEscape(owner), url.PathEscape(target.GistID))}}, nil
		}
	}

	var ranked []rankedRepoCandidate
	for key, f := range gist.Files {
		name := strings.TrimSpace(f.Filename)
		if name == "" {
			name = key
		}
		if f.Size <= 0 || f.Size > maxExpandedFileBytes || !isAllowedGistFilename(name) {
			continue
		}
		score := 2
		if hasProxyKeyword(strings.TrimSuffix(strings.ToLower(name), strings.ToLower(path.Ext(name)))) {
			score = 1
		}
		ranked = append(ranked, rankedRepoCandidate{
			path:  name,
			url:   fmt.Sprintf("%s/%s/%s/raw/%s", e.gistRawBase, url.PathEscape(owner), url.PathEscape(target.GistID), url.PathEscape(name)),
			score: score,
			depth: 0,
		})
	}
	return ExpandResult{URLs: selectTopCandidates(ranked, e.maxFilesPerRepo)}, nil
}

func (e *RepoExpander) expandGitLab(ctx context.Context, target ExpandTarget) (ExpandResult, error) {
	encoded := url.PathEscape(target.ProjectPath)
	ref := target.Ref
	if ref == "" {
		projEndpoint := fmt.Sprintf("%s/projects/%s", e.gitlabAPIBase, encoded)
		body, status, _, err := e.doGET(ctx, projEndpoint, false, "", maxExpandAPIBytes)
		if err != nil {
			return ExpandResult{Transient: true}, err
		}
		if status == http.StatusTooManyRequests || status >= 500 {
			return ExpandResult{Transient: true}, fmt.Errorf("gitlab project API HTTP %d", status)
		}
		if status < 200 || status >= 300 {
			return ExpandResult{}, nil
		}
		var proj struct {
			DefaultBranch string `json:"default_branch"`
		}
		if err := json.Unmarshal(body, &proj); err != nil || strings.TrimSpace(proj.DefaultBranch) == "" {
			return ExpandResult{}, nil
		}
		ref = strings.TrimSpace(proj.DefaultBranch)
	}

	params := url.Values{}
	params.Set("recursive", "true")
	params.Set("per_page", "100")
	params.Set("ref", ref)
	if target.Subdir != "" {
		params.Set("path", target.Subdir)
	}
	treeEndpoint := fmt.Sprintf("%s/projects/%s/repository/tree?%s", e.gitlabAPIBase, encoded, params.Encode())
	body, status, _, err := e.doGET(ctx, treeEndpoint, false, "", maxExpandAPIBytes)
	if err != nil {
		return ExpandResult{Transient: true}, err
	}
	if status == http.StatusTooManyRequests || status >= 500 {
		return ExpandResult{Transient: true}, fmt.Errorf("gitlab tree API HTTP %d", status)
	}
	if status < 200 || status >= 300 {
		return ExpandResult{}, nil
	}

	var items []struct {
		Path string `json:"path"`
		Type string `json:"type"`
	}
	if err := json.Unmarshal(body, &items); err != nil {
		return ExpandResult{}, fmt.Errorf("decode gitlab tree: %w", err)
	}

	var ranked []rankedRepoCandidate
	for _, item := range items {
		if item.Type != "blob" {
			continue
		}
		score, ok := rankRepoFile(item.Path, target.Subdir)
		if !ok {
			continue
		}
		rawURL := fmt.Sprintf("%s/%s/-/raw/%s/%s", e.gitlabWebBase, escapeURLPath(target.ProjectPath), escapeURLPath(ref), escapeURLPath(item.Path))
		ranked = append(ranked, rankedRepoCandidate{
			path:  item.Path,
			url:   rawURL,
			score: score,
			depth: pathDepth(relativeToSubdir(item.Path, target.Subdir)),
		})
	}
	return ExpandResult{URLs: selectTopCandidates(ranked, e.maxFilesPerRepo)}, nil
}

func (e *RepoExpander) doGET(ctx context.Context, endpoint string, isGitHubAPI bool, githubToken string, maxBytes int64) ([]byte, int, http.Header, error) {
	if config.IsWebsiteBlocked(endpoint) {
		return nil, 0, nil, fmt.Errorf("searxng: expand target blocked by website blacklist")
	}
	reqCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	if e.validateURL != nil {
		if err := e.validateURL(reqCtx, endpoint); err != nil {
			return nil, 0, nil, err
		}
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, nil, err
	}
	req.Header.Set("User-Agent", searxngUserAgent)
	if isGitHubAPI {
		req.Header.Set("Accept", "application/vnd.github+json")
		if githubToken != "" && strings.EqualFold(req.URL.Hostname(), e.githubAPIHost) {
			req.Header.Set("Authorization", "Bearer "+githubToken)
		}
	} else {
		req.Header.Set("Accept", "application/json, text/plain;q=0.9, */*;q=0.5")
	}

	client := e.client()
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
	if err != nil {
		return nil, resp.StatusCode, resp.Header, err
	}
	return body, resp.StatusCode, resp.Header, nil
}

func (e *RepoExpander) client() *http.Client {
	if e.httpClient != nil {
		return e.httpClient
	}
	c := support.NewStrictPublicOutboundHTTPClient(0)
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("too many redirects")
		}
		if len(via) > 0 && !strings.EqualFold(req.URL.Hostname(), via[0].URL.Hostname()) {
			req.Header.Del("Authorization")
		}
		target := req.URL.String()
		if config.IsWebsiteBlocked(target) {
			return fmt.Errorf("redirect blocked by website blacklist")
		}
		_, err := support.ValidatePublicOutboundHTTPURLContext(req.Context(), target)
		return err
	}
	return c
}

func (e *RepoExpander) isGitHubRateLimited(token string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.githubRateLimitedUntil.IsZero() || !e.now().Before(e.githubRateLimitedUntil) {
		return false
	}
	return e.githubRateLimitedToken == token
}

func (e *RepoExpander) handleGitHubRateLimit(token string, status int, headers http.Header, body []byte) bool {
	if status != http.StatusForbidden && status != http.StatusTooManyRequests {
		return false
	}
	remaining := strings.TrimSpace(headers.Get("X-RateLimit-Remaining"))
	bodyLower := strings.ToLower(string(body))
	if status != http.StatusTooManyRequests && remaining != "0" && !strings.Contains(bodyLower, "rate limit") {
		return false
	}
	now := e.now()
	until := now.Add(defaultRateLimitBackoff)
	if resetRaw := strings.TrimSpace(headers.Get("X-RateLimit-Reset")); resetRaw != "" {
		if resetUnix, err := strconv.ParseInt(resetRaw, 10, 64); err == nil {
			resetAt := time.Unix(resetUnix, 0).UTC()
			if resetAt.After(now) {
				if resetAt.Sub(now) > maxRateLimitBackoff {
					until = now.Add(maxRateLimitBackoff)
				} else {
					until = resetAt
				}
			}
		}
	}
	e.mu.Lock()
	if e.githubRateLimitedToken != token || until.After(e.githubRateLimitedUntil) {
		e.githubRateLimitedToken = token
		e.githubRateLimitedUntil = until
	}
	e.mu.Unlock()
	return true
}

func (e *RepoExpander) githubRawURL(owner, repo, ref, filePath string) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s",
		e.githubRawBase,
		url.PathEscape(owner),
		url.PathEscape(repo),
		escapeURLPath(ref),
		escapeURLPath(filePath),
	)
}

type rankedRepoCandidate struct {
	path  string
	url   string
	score int
	depth int
}

func selectTopCandidates(candidates []rankedRepoCandidate, limit int) []string {
	if len(candidates) == 0 || limit <= 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score < candidates[j].score
		}
		if candidates[i].depth != candidates[j].depth {
			return candidates[i].depth < candidates[j].depth
		}
		return candidates[i].path < candidates[j].path
	})
	out := make([]string, 0, min(len(candidates), limit))
	seen := make(map[string]struct{}, min(len(candidates), limit))
	for _, cand := range candidates {
		if _, dup := seen[cand.url]; dup {
			continue
		}
		seen[cand.url] = struct{}{}
		out = append(out, cand.url)
		if len(out) >= limit {
			break
		}
	}
	return out
}

// rankRepoFile scores a file path inside a repository or directory for its
// likelihood of being a direct proxy list. Lower scores are preferred; ok=false
// skips metadata, source code, and per-country/badge explosion trees.
func rankRepoFile(filePath, subdir string) (int, bool) {
	rel := relativeToSubdir(filePath, subdir)
	if rel == "" {
		return 0, false
	}
	segs := splitNonEmptyPath(rel)
	if len(segs) == 0 {
		return 0, false
	}
	// Check subdirectories below the target folder to avoid per-country or
	// badge file explosions (e.g. proxies/badges/, proxies/countries/).
	for _, dir := range segs[:len(segs)-1] {
		if isSkippedRepoDir(dir) {
			return 0, false
		}
	}

	base := strings.ToLower(segs[len(segs)-1])
	if isSkippedRepoFilename(base) {
		return 0, false
	}
	ext := strings.ToLower(path.Ext(base))
	stem := strings.TrimSuffix(base, ext)

	parentHasKeyword := false
	for _, seg := range splitNonEmptyPath(filePath) {
		if seg == segs[len(segs)-1] {
			continue
		}
		if hasProxyKeyword(strings.ToLower(seg)) {
			parentHasKeyword = true
			break
		}
	}

	switch ext {
	case ".txt", ".list":
		if hasProxyKeyword(stem) {
			return 1, true
		}
		if parentHasKeyword {
			return 2, true
		}
		if len(segs) <= 2 {
			return 3, true
		}
		return 0, false
	case ".csv", ".json":
		if hasProxyKeyword(stem) {
			return 4, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func isAllowedGistFilename(filename string) bool {
	base := strings.ToLower(strings.TrimSpace(path.Base(filename)))
	if base == "" || base == "." || base == "/" {
		return false
	}
	if isSkippedRepoFilename(base) || hasDisallowedExtension(base) {
		return false
	}
	ext := strings.ToLower(path.Ext(base))
	return ext == "" || ext == ".txt" || ext == ".list" || ext == ".csv" || ext == ".json"
}

func isSkippedRepoDir(dir string) bool {
	lower := strings.ToLower(strings.TrimSpace(dir))
	if lower == "" || strings.HasPrefix(lower, ".") {
		return true
	}
	switch lower {
	case "badges", "badge", "countries", "country", "by-country", "by_country",
		"geo", "geolocation", "regions", "region", "cities", "city",
		"asn", "asns", "isp", "isps", "ports", "port",
		"docs", "doc", "documentation", "test", "tests", "__tests__", "spec", "specs",
		"scripts", "script", "src", "cmd", "pkg", "internal", "lib", "bin",
		"build", "dist", "node_modules", "vendor", "assets", "asset",
		"images", "image", "img", "icons", "static", "public", "templates",
		"archive", "archives", "history", "old", "backup", "backups",
		"examples", "example", "samples", "sample", "fixtures", "benchmarks",
		"tools", "docker", "deploy", "k8s", "helm", "ci", "workflows":
		return true
	default:
		return false
	}
}

func isPromisingProxyDir(dir string) bool {
	lower := strings.ToLower(strings.TrimSpace(dir))
	return lower == "out" || lower == "files" || hasProxyKeyword(lower)
}

func isSkippedRepoFilename(lowerBase string) bool {
	if lowerBase == "" || strings.HasPrefix(lowerBase, ".") {
		return true
	}
	switch lowerBase {
	case "readme", "readme.txt", "readme.md", "license", "license.txt", "license.md",
		"licence", "licence.txt", "copying", "notice", "authors", "contributors",
		"contributing", "changelog", "changes", "history", "code_of_conduct",
		"security", "funding", "support", "todo", "todo.txt", "notes", "notes.txt",
		"credits", "credits.txt", "acknowledgements", "requirements.txt",
		"requirements-dev.txt", "constraints.txt", "robots.txt", "humans.txt",
		"ads.txt", "cname", "version", "version.txt", "makefile", "dockerfile",
		"package.json", "package-lock.json", "tsconfig.json", "jsconfig.json",
		"composer.json", "manifest.json", "bower.json", "go.mod", "go.sum",
		"stats.json", "stat.json", "statistics.json", "meta.json", "metadata.json",
		"summary.json", "info.json", "status.json", "config.json", "settings.json",
		"schema.json", "count.json", "counts.json", "index.json",
		"sources.json", "sources.txt", "urls.txt", "links.txt", "sites.txt",
		"blacklist.txt", "blocklist.txt", "whitelist.txt", "allowlist.txt",
		"exclude.txt", "ignore.txt", "bad.txt", "dead.txt", "failed.txt", "invalid.txt":
		return true
	}
	for _, prefix := range []string{"readme.", "license.", "licence.", "requirements", "stats.", "statistics.", "meta.", "metadata.", "config.", "settings."} {
		if strings.HasPrefix(lowerBase, prefix) {
			return true
		}
	}
	return false
}

func hasProxyKeyword(value string) bool {
	for _, token := range splitIdentifierTokens(value) {
		switch token {
		case "proxy", "proxies", "proxylist", "http", "https", "socks", "socks4", "socks5",
			"all", "alive", "live", "working", "checked", "valid", "fresh", "verified",
			"free", "elite", "anon", "anonymous", "mix", "mixed", "combined", "data",
			"list", "lists", "output", "result", "results", "protocol", "protocols":
			return true
		}
	}
	return false
}

func splitIdentifierTokens(value string) []string {
	return strings.FieldsFunc(strings.ToLower(value), func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9')
	})
}

func detectGitHubBranch(owner, repo, apiURL, downloadURL, htmlURL string) string {
	if apiURL != "" {
		if parsed, err := url.Parse(apiURL); err == nil {
			if ref := strings.TrimSpace(parsed.Query().Get("ref")); ref != "" {
				return ref
			}
		}
	}
	ownerLower := strings.ToLower(owner)
	repoLower := strings.ToLower(repo)
	if downloadURL != "" {
		if parsed, err := url.Parse(downloadURL); err == nil {
			segs := splitNonEmptyPath(parsed.Path)
			// /{owner}/{repo}/{branch}/{file...}
			if len(segs) >= 4 && strings.ToLower(segs[0]) == ownerLower && strings.ToLower(segs[1]) == repoLower {
				return segs[2]
			}
		}
	}
	if htmlURL != "" {
		if parsed, err := url.Parse(htmlURL); err == nil {
			segs := splitNonEmptyPath(parsed.Path)
			// /{owner}/{repo}/{blob|tree}/{branch}/{path...}
			if len(segs) >= 5 && strings.ToLower(segs[0]) == ownerLower && strings.ToLower(segs[1]) == repoLower &&
				(segs[2] == "blob" || segs[2] == "tree") {
				return segs[3]
			}
		}
	}
	return ""
}

func relativeToSubdir(filePath, subdir string) string {
	cleanPath := strings.Trim(strings.TrimSpace(filePath), "/")
	cleanSubdir := strings.Trim(strings.TrimSpace(subdir), "/")
	if cleanSubdir == "" {
		return cleanPath
	}
	if cleanPath == cleanSubdir {
		return ""
	}
	return strings.TrimPrefix(cleanPath, cleanSubdir+"/")
}

func pathDepth(relPath string) int {
	segs := splitNonEmptyPath(relPath)
	if len(segs) == 0 {
		return 0
	}
	return len(segs) - 1
}

func escapeURLPath(p string) string {
	segs := splitNonEmptyPath(p)
	for i, seg := range segs {
		segs[i] = url.PathEscape(seg)
	}
	return strings.Join(segs, "/")
}
