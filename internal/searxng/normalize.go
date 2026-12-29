package searxng

import (
	"net"
	"net/url"
	"path"
	"strings"

	"maglane/internal/config"
	"maglane/internal/support"
)

const maxCandidateURLLength = 2048

// NormalizeCandidateURL canonicalizes a search result URL for plain-HTTP
// scraping and rejects URLs that cannot contain scrapable proxy lists (e.g.
// non-HTTP schemes, binary/media/source files, social/video/documentation
// platforms, documentation paths, or non-raw GitHub/Gist/GitLab pages).
// Common code-host viewer URLs (GitHub blob/raw, Gist pages, GitLab blob,
// Pastebin paste pages) are rewritten to their raw text endpoints.
func NormalizeCandidateURL(raw string) (string, bool) {
	parsed, host, ok := parseCanonicalHTTPURL(raw)
	if !ok {
		return "", false
	}

	if isNoiseDomain(host) || isDocumentationHost(host) {
		return "", false
	}
	if hasDisallowedExtension(parsed.Path) {
		return "", false
	}

	if rewritten, ok := rewriteKnownHostURL(parsed, host); ok {
		parsed = rewritten
		host = strings.ToLower(parsed.Hostname())
	} else if isRejectedCodeHostPage(host, parsed.Path) {
		return "", false
	}

	if hasDisallowedExtension(parsed.Path) {
		return "", false
	}
	if isDocumentationPath(host, parsed.Path) {
		return "", false
	}

	result := parsed.String()
	if len(result) > maxCandidateURLLength {
		return "", false
	}
	return result, true
}

// FilterCandidateURL normalizes raw and enforces Maglane's public-only literal
// guard, regardless of ALLOW_PRIVATE_NETWORK_EGRESS, and the website blocklist,
// so untrusted search results never take a slot for an internal or
// admin-blocked target.
func FilterCandidateURL(raw string) (string, bool) {
	normalized, ok := NormalizeCandidateURL(raw)
	if !ok {
		return "", false
	}
	if _, err := support.ValidatePublicOutboundHTTPLiteral(normalized); err != nil {
		return "", false
	}
	if config.IsWebsiteBlocked(normalized) {
		return "", false
	}
	return normalized, true
}

func parseCanonicalHTTPURL(raw string) (*url.URL, string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > maxCandidateURLLength {
		return nil, "", false
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return nil, "", false
	}

	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, "", false
	}
	if parsed.User != nil {
		return nil, "", false
	}
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host == "" {
		return nil, "", false
	}

	port := parsed.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	parsed.Scheme = scheme
	if port != "" {
		parsed.Host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		parsed.Host = "[" + host + "]"
	} else {
		parsed.Host = host
	}
	parsed.Fragment = ""
	return parsed, host, true
}

func rewriteKnownHostURL(parsed *url.URL, host string) (*url.URL, bool) {
	rawURL := func(host, path string) *url.URL {
		clone := *parsed
		clone.Scheme = "https"
		clone.Host = host
		clone.Path = path
		clone.RawPath = ""
		clone.RawQuery = ""
		return &clone
	}
	switch host {
	case "github.com", "www.github.com":
		// https://github.com/{owner}/{repo}/blob/{ref}/{file...} -> https://raw.githubusercontent.com/{owner}/{repo}/{ref}/{file...}
		// https://github.com/{owner}/{repo}/raw/{ref}/{file...}  -> https://raw.githubusercontent.com/{owner}/{repo}/{ref}/{file...}
		segments := splitNonEmptyPath(parsed.Path)
		if len(segments) >= 5 && (segments[2] == "blob" || segments[2] == "raw") && !isReservedGitHubRoot(segments[0]) {
			rawPath := "/" + segments[0] + "/" + segments[1] + "/" + strings.Join(segments[3:], "/")
			return rawURL("raw.githubusercontent.com", rawPath), true
		}
	case "gist.github.com", "www.gist.github.com":
		// https://gist.github.com/{user}/{gistID}[/{rev}] -> https://gist.githubusercontent.com/{user}/{gistID}/raw
		// https://gist.github.com/{user}/{gistID}/raw[/{rev}][/{file...}] -> https://gist.githubusercontent.com/{user}/{gistID}/raw[/{file...}]
		segments := splitNonEmptyPath(parsed.Path)
		if len(segments) >= 2 && !isReservedGitHubRoot(segments[0]) && isGistID(segments[1]) {
			rawPath, ok := canonicalGistRawPath(segments)
			if ok {
				return rawURL("gist.githubusercontent.com", rawPath), true
			}
		}
	case "gist.githubusercontent.com":
		// Unpin commit-hashed raw gist URLs so subscriptions follow updates.
		segments := splitNonEmptyPath(parsed.Path)
		if len(segments) >= 4 && strings.EqualFold(segments[2], "raw") && isCommitHash(segments[3]) {
			rawPath := "/" + segments[0] + "/" + segments[1] + "/raw"
			if len(segments) >= 5 {
				rawPath += "/" + strings.Join(segments[4:], "/")
			}
			return rawURL("gist.githubusercontent.com", rawPath), true
		}
	case "gitlab.com", "www.gitlab.com":
		// https://gitlab.com/{group...}/{project}/-/blob/{ref}/{file...} -> /-/raw/{ref}/{file...}
		if idx := strings.Index(parsed.Path, "/-/blob/"); idx > 0 {
			return rawURL("gitlab.com", parsed.Path[:idx]+"/-/raw/"+parsed.Path[idx+len("/-/blob/"):]), true
		}
	case "pastebin.com", "www.pastebin.com":
		segments := splitNonEmptyPath(parsed.Path)
		if len(segments) == 1 && isPastebinPasteID(segments[0]) {
			return rawURL("pastebin.com", "/raw/"+segments[0]), true
		}
	}
	return nil, false
}

func canonicalGistRawPath(segments []string) (string, bool) {
	base := "/" + segments[0] + "/" + segments[1] + "/raw"
	switch len(segments) {
	case 2:
		return base, true
	case 3:
		if strings.EqualFold(segments[2], "raw") || isCommitHash(segments[2]) {
			return base, true
		}
		return "", false
	default:
		if !strings.EqualFold(segments[2], "raw") {
			return "", false
		}
		rest := segments[3:]
		if len(rest) > 0 && isCommitHash(rest[0]) {
			rest = rest[1:]
		}
		if len(rest) == 0 {
			return base, true
		}
		return base + "/" + strings.Join(rest, "/"), true
	}
}

func isRejectedCodeHostPage(host, rawPath string) bool {
	switch host {
	case "github.com", "www.github.com", "gist.github.com", "www.gist.github.com":
		// Any valid file URL on github.com or gist.github.com is rewritten to
		// raw.githubusercontent.com or gist.githubusercontent.com above.
		// Repo roots, folder trees, profiles, issues, wikis, etc. are never
		// direct plain-HTTP proxy sources (expandable repos/trees/gists are
		// expanded before normalization).
		return true
	case "gitlab.com", "www.gitlab.com":
		// Only raw endpoints and raw snippets are direct plain-HTTP proxy files;
		// repo roots, /-/tree/, issues, merge requests, and profiles are rejected.
		if strings.Contains(rawPath, "/-/raw/") || strings.Contains(rawPath, "/-/snippets/") && strings.HasSuffix(strings.TrimRight(rawPath, "/"), "/raw") {
			return false
		}
		segments := splitNonEmptyPath(rawPath)
		// Legacy GitLab raw URL: /{group}/{project}/raw/{ref}/{file...}
		if len(segments) >= 5 && segments[2] == "raw" && !isReservedGitLabRoot(segments[0]) {
			return false
		}
		return true
	default:
		return false
	}
}

func isReservedGitHubRoot(segment string) bool {
	switch strings.ToLower(strings.TrimSpace(segment)) {
	case "", "topics", "search", "login", "signup", "pricing", "features",
		"marketplace", "explore", "sponsors", "about", "orgs", "settings",
		"discover", "starred", "forked", "trending", "collections", "events",
		"notifications", "pulls", "issues", "codespaces", "enterprise", "team",
		"security", "customer-stories", "readme", "site", "contact", "new":
		return true
	default:
		return false
	}
}

func isReservedGitLabRoot(segment string) bool {
	switch strings.ToLower(strings.TrimSpace(segment)) {
	case "", "explore", "users", "groups", "help", "dashboard", "search",
		"admin", "projects", "snippets", "api", "oauth", "assets", "public",
		"pricing", "features", "customers", "company", "blog", "topics", "releases":
		return true
	default:
		return false
	}
}

func isGistID(segment string) bool {
	if len(segment) >= 20 && len(segment) <= 64 {
		return isHexString(segment)
	}
	if len(segment) >= 5 && len(segment) <= 12 {
		for _, r := range segment {
			if r < '0' || r > '9' {
				return false
			}
		}
		return true
	}
	return false
}

func isCommitHash(segment string) bool {
	return len(segment) == 40 && isHexString(segment)
}

func isHexString(segment string) bool {
	if segment == "" {
		return false
	}
	for _, r := range segment {
		switch {
		case r >= '0' && r <= '9':
		case r >= 'a' && r <= 'f':
		case r >= 'A' && r <= 'F':
		default:
			return false
		}
	}
	return true
}

func isPastebinPasteID(segment string) bool {
	if len(segment) < 6 || len(segment) > 16 {
		return false
	}
	switch strings.ToLower(segment) {
	case "archive", "trends", "login", "signup", "settings", "messages", "alerts", "search", "pro", "faq", "tools", "doc_api", "scraping", "contact", "dmca", "privacy":
		return false
	}
	for _, r := range segment {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		default:
			return false
		}
	}
	return true
}

func splitNonEmptyPath(rawPath string) []string {
	parts := strings.Split(rawPath, "/")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func isNoiseDomain(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	switch host {
	case "youtube.com", "youtu.be", "reddit.com", "twitter.com", "x.com",
		"facebook.com", "instagram.com", "tiktok.com", "linkedin.com",
		"wikipedia.org", "stackoverflow.com", "stackexchange.com",
		"medium.com", "quora.com", "pinterest.com", "twitch.tv",
		"discord.com", "discord.gg", "t.me", "telegram.me",
		"google.com", "bing.com", "duckduckgo.com", "yahoo.com", "baidu.com", "yandex.com",
		"amazon.com", "play.google.com", "apps.apple.com", "npmjs.com", "pypi.org",
		"readthedocs.io", "readthedocs.org", "gitbook.io", "swagger.io",
		"postman.com", "rapidapi.com", "dev.to", "hashnode.dev", "substack.com",
		"blogger.com", "wordpress.com", "wixsite.com", "notion.so", "notion.site",
		"confluence.atlassian.com", "learn.microsoft.com", "developer.mozilla.org",
		"developers.google.com", "cloud.google.com", "aws.amazon.com",
		"hub.docker.com", "pkg.go.dev", "crates.io", "rubygems.org",
		"packagist.org", "nuget.org", "mvnrepository.com", "man7.org",
		"linux.die.net", "geeksforgeeks.org", "w3schools.com", "tutorialspoint.com",
		"baeldung.com", "digitalocean.com", "cloudflare.com", "vercel.com",
		"netlify.com", "heroku.com":
		return true
	}
	for _, suffix := range []string{
		".youtube.com", ".reddit.com", ".twitter.com", ".x.com",
		".facebook.com", ".instagram.com", ".tiktok.com", ".linkedin.com",
		".wikipedia.org", ".stackoverflow.com", ".stackexchange.com",
		".medium.com", ".quora.com", ".google.com", ".bing.com", ".duckduckgo.com",
		".readthedocs.io", ".readthedocs.org", ".gitbook.io", ".dev.to",
		".wordpress.com", ".blogspot.com", ".substack.com", ".notion.site",
		".aws.amazon.com", ".cloudflare.com", ".digitalocean.com",
	} {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	return false
}

func isDocumentationHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	for _, prefix := range []string{
		"docs.", "doc.", "developer.", "developers.", "devdocs.",
		"apidocs.", "api-docs.", "wiki.", "help.", "support.",
		"kb.", "learn.", "blog.", "forum.", "forums.", "community.",
		"status.", "man.",
	} {
		if strings.HasPrefix(host, prefix) {
			return true
		}
	}
	return false
}

func isDocumentationPath(host, rawPath string) bool {
	switch host {
	case "raw.githubusercontent.com", "gist.githubusercontent.com", "pastebin.com":
		return false
	}
	if hasRawListExtension(rawPath) {
		return false
	}
	for _, seg := range splitNonEmptyPath(rawPath) {
		switch strings.ToLower(seg) {
		case "docs", "doc", "documentation", "api-docs", "apidocs",
			"api-reference", "reference", "swagger", "openapi", "redoc",
			"blog", "blogs", "article", "articles", "post", "posts", "news",
			"guide", "guides", "tutorial", "tutorials", "wiki", "kb",
			"faq", "help", "support", "forum", "forums", "community",
			"changelog", "pricing", "about", "contact", "privacy", "terms",
			"legal", "login", "signup", "register", "signin", "careers", "jobs", "press":
			return true
		}
	}
	return false
}

func hasRawListExtension(rawPath string) bool {
	switch strings.ToLower(path.Ext(strings.TrimSpace(rawPath))) {
	case ".txt", ".list", ".csv", ".json":
		return true
	default:
		return false
	}
}

func hasDisallowedExtension(rawPath string) bool {
	ext := strings.ToLower(path.Ext(strings.TrimSpace(rawPath)))
	switch ext {
	case ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico", ".bmp",
		".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
		".zip", ".tar", ".gz", ".tgz", ".bz2", ".xz", ".7z", ".rar",
		".exe", ".msi", ".dmg", ".pkg", ".deb", ".rpm", ".apk", ".iso",
		".mp3", ".mp4", ".avi", ".mov", ".mkv", ".webm", ".wav", ".ogg",
		".woff", ".woff2", ".ttf", ".otf", ".eot", ".css", ".map",
		".md", ".markdown", ".rst", ".adoc",
		".py", ".pyc", ".js", ".mjs", ".cjs", ".ts", ".tsx", ".jsx",
		".go", ".rs", ".java", ".class", ".jar", ".c", ".cc", ".cpp", ".h", ".hpp",
		".cs", ".rb", ".sh", ".bash", ".zsh", ".bat", ".cmd", ".ps1",
		".yml", ".yaml", ".toml", ".ini", ".cfg", ".lock", ".sql",
		".vue", ".svelte", ".scss", ".sass", ".less":
		return true
	default:
		return false
	}
}
