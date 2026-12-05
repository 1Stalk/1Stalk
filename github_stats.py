#!/usr/bin/env python3

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import ssl
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlencode


API_HOST = "api.github.com"
CACHE_VERSION = 1
DEFAULT_MAX_WORKERS = 10
DEFAULT_TIMEOUT = 30.0
CONTRIBUTOR_RETRY_DELAYS = (2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 8.0, 8.0, 8.0, 8.0)


@dataclass(frozen=True)
class RepoInfo:
    name_with_owner: str
    is_empty: bool
    pushed_at: Optional[str]


class GitHubClient:
    """
    Lightweight, zero-dependency GitHub API client using thread-local persistent
    HTTPS Keep-Alive connections and gzip compression.
    """

    def __init__(
        self,
        access_token: str,
        host: str = API_HOST,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        self.access_token = access_token
        self.host = host
        self.timeout = timeout
        self._ssl_context = ssl.create_default_context()
        self._local = threading.local()
        self._connections: List[http.client.HTTPSConnection] = []
        self._conn_lock = threading.Lock()
        self._base_headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/vnd.github+json",
            "Accept-Encoding": "gzip",
            "User-Agent": "1Stalk-github-stats",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def __enter__(self) -> "GitHubClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _get_connection(self) -> http.client.HTTPSConnection:
        conn: Optional[http.client.HTTPSConnection] = getattr(
            self._local, "conn", None
        )
        if conn is None:
            conn = http.client.HTTPSConnection(
                self.host, timeout=self.timeout, context=self._ssl_context
            )
            self._local.conn = conn
            with self._conn_lock:
                self._connections.append(conn)
        return conn

    def _reset_connection(self) -> None:
        conn: Optional[http.client.HTTPSConnection] = getattr(
            self._local, "conn", None
        )
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    def close(self) -> None:
        with self._conn_lock:
            for conn in self._connections:
                try:
                    conn.close()
                except Exception:
                    pass
            self._connections.clear()
        self._local.conn = None

    def _request_json(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        extra_headers: Optional[Dict[str, str]] = None,
        max_retries: int = 3,
    ) -> Tuple[int, Any]:
        headers = dict(self._base_headers)
        if extra_headers:
            headers.update(extra_headers)

        for attempt in range(max_retries):
            try:
                conn = self._get_connection()
                conn.request(method, path, body=body, headers=headers)
                response = conn.getresponse()
                raw = response.read()
                status = response.status
                encoding = (response.getheader("Content-Encoding") or "").lower()
                retry_after = response.getheader("Retry-After")
                ratelimit_remaining = response.getheader("X-RateLimit-Remaining")
            except (
                http.client.HTTPException,
                OSError,
                TimeoutError,
            ) as exc:
                self._reset_connection()
                if attempt + 1 >= max_retries:
                    print(f"HTTP transport error on {method} {path}: {exc}")
                    return 0, None
                time.sleep(0.5 * (2**attempt))
                continue

            if status == 429 or (status == 403 and ratelimit_remaining == "0"):
                if attempt + 1 < max_retries:
                    delay = 2.0 * (2**attempt)
                    if retry_after and retry_after.isdigit():
                        delay = min(float(retry_after), 30.0)
                    time.sleep(delay)
                    continue
                return status, None

            if status in (500, 502, 503, 504):
                self._reset_connection()
                if attempt + 1 < max_retries:
                    time.sleep(1.0 * (2**attempt))
                    continue
                return status, None

            if status in (202, 204) or not raw:
                return status, None

            if "gzip" in encoding:
                raw = gzip.decompress(raw)

            try:
                return status, json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                print(f"JSON decode error on {method} {path} (HTTP {status}): {exc}")
                return status, None

        return 0, None

    def query_graphql(
        self, query: str, variables: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"query": query}
        if variables:
            payload["variables"] = variables
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        status, data = self._request_json(
            "POST",
            "/graphql",
            body=body,
            extra_headers={"Content-Type": "application/json"},
        )
        if status == 401:
            raise RuntimeError(
                "GitHub API returned 401 Unauthorized. Check ACCESS_TOKEN."
            )
        if status != 200 or not isinstance(data, dict):
            raise RuntimeError(
                f"GitHub GraphQL request failed with HTTP status {status}."
            )
        if data.get("errors"):
            print(f"GraphQL warnings/errors: {data['errors']}")
        return data

    def query_rest(
        self, path: str, params: Optional[Dict[str, Any]] = None
    ) -> Tuple[int, Any]:
        normalized = path if path.startswith("/") else f"/{path}"
        if params:
            normalized = f"{normalized}?{urlencode(params)}"
        return self._request_json("GET", normalized)


class Queries:
    """
    Dynamic GraphQL query builders for GitHub API v4.
    """

    @staticmethod
    def repos_overview(
        fetch_owned: bool = True,
        fetch_contrib: bool = False,
        include_contrib_years: bool = False,
    ) -> str:
        var_defs: List[str] = []
        viewer_fields: List[str] = []

        if include_contrib_years:
            viewer_fields.append(
                """
    login
    name
    contributionsCollection {
      contributionYears
    }"""
            )

        repo_nodes = """
      pageInfo {
        hasNextPage
        endCursor
      }
      nodes {
        nameWithOwner
        isEmpty
        pushedAt
        stargazers {
          totalCount
        }
        forkCount
        languages(first: 10, orderBy: {field: SIZE, direction: DESC}) {
          edges {
            size
            node {
              name
              color
            }
          }
        }
      }"""

        if fetch_owned:
            var_defs.append("$ownedCursor: String")
            viewer_fields.append(
                f"""
    repositories(
      first: 100,
      orderBy: {{field: UPDATED_AT, direction: DESC}},
      isFork: false,
      ownerAffiliations: [OWNER, COLLABORATOR, ORGANIZATION_MEMBER],
      after: $ownedCursor
    ) {{{repo_nodes}
    }}"""
            )

        if fetch_contrib:
            var_defs.append("$contribCursor: String")
            viewer_fields.append(
                f"""
    repositoriesContributedTo(
      first: 100,
      includeUserRepositories: false,
      orderBy: {{field: UPDATED_AT, direction: DESC}},
      contributionTypes: [COMMIT, PULL_REQUEST, REPOSITORY, PULL_REQUEST_REVIEW],
      after: $contribCursor
    ) {{{repo_nodes}
    }}"""
            )

        var_header = f"({', '.join(var_defs)})" if var_defs else ""
        body = "\n".join(viewer_fields)
        return f"query{var_header} {{\n  viewer {{{body}\n  }}\n}}"

    @staticmethod
    def contribs_by_year(year: int) -> str:
        return (
            f"    year{year}: contributionsCollection(\n"
            f'      from: "{year}-01-01T00:00:00Z",\n'
            f'      to: "{year + 1}-01-01T00:00:00Z"\n'
            f"    ) {{\n"
            f"      contributionCalendar {{\n"
            f"        totalContributions\n"
            f"      }}\n"
            f"    }}"
        )

    @classmethod
    def all_contribs(cls, years: List[int]) -> str:
        by_years = "\n".join(cls.contribs_by_year(int(y)) for y in years)
        return f"query {{\n  viewer {{\n{by_years}\n  }}\n}}"


class ContributorsCache:
    """
    Incremental on-disk cache for /repos/{repo}/stats/contributors keyed by
    repository pushedAt timestamp.
    """

    def __init__(self, path: Optional[str], username: str) -> None:
        self.path = Path(path) if path else None
        self.username = username
        self._initial_raw: Optional[str] = None
        self.entries: Dict[str, Dict[str, Any]] = {}
        self.updated: bool = False
        self.content_hash: str = ""
        self._load()

    def _load(self) -> None:
        if self.path is None or not self.path.is_file():
            return
        try:
            raw = self.path.read_text(encoding="utf-8")
            parsed = json.loads(raw)
        except (OSError, json.JSONDecodeError):
            return
        if (
            not isinstance(parsed, dict)
            or parsed.get("version") != CACHE_VERSION
            or str(parsed.get("username", "")).lower() != self.username.lower()
            or not isinstance(parsed.get("repos"), dict)
        ):
            return
        self._initial_raw = raw
        self.entries = parsed["repos"]

    def get(self, repo: RepoInfo) -> Optional[Tuple[int, int]]:
        if not repo.pushed_at:
            return None
        entry = self.entries.get(repo.name_with_owner)
        if not isinstance(entry, dict):
            return None
        if entry.get("pushed_at") != repo.pushed_at:
            return None
        additions = entry.get("additions")
        deletions = entry.get("deletions")
        if isinstance(additions, int) and isinstance(deletions, int):
            return additions, deletions
        return None

    def get_stale_fallback(self, repo_name: str) -> Optional[Tuple[int, int]]:
        entry = self.entries.get(repo_name)
        if not isinstance(entry, dict):
            return None
        additions = entry.get("additions")
        deletions = entry.get("deletions")
        if isinstance(additions, int) and isinstance(deletions, int):
            return additions, deletions
        return None

    def save(self, new_entries: Dict[str, Dict[str, Any]]) -> None:
        if self.path is None:
            return
        payload = {
            "version": CACHE_VERSION,
            "username": self.username,
            "repos": new_entries,
        }
        serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        self.content_hash = hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:16]
        if serialized == self._initial_raw:
            self.updated = False
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(serialized, encoding="utf-8")
        self.updated = True


class Stats:
    """
    Retrieve and aggregate GitHub profile statistics concurrently.
    """

    def __init__(
        self,
        username: str,
        access_token: str,
        exclude_repos: Optional[Set[str]] = None,
        exclude_langs: Optional[Set[str]] = None,
        ignore_forked_repos: bool = False,
        cache_path: Optional[str] = None,
        max_workers: int = DEFAULT_MAX_WORKERS,
        client: Optional[GitHubClient] = None,
        retry_delays: Tuple[float, ...] = CONTRIBUTOR_RETRY_DELAYS,
    ) -> None:
        self.username = username
        self._ignore_forked_repos = ignore_forked_repos
        self._exclude_repos = set(exclude_repos) if exclude_repos else set()
        self._exclude_langs = {x.lower() for x in exclude_langs} if exclude_langs else set()
        self._max_workers = max(1, max_workers)
        self._retry_delays = retry_delays
        self._owns_client = client is None
        self.client = client if client is not None else GitHubClient(access_token)
        self.cache = ContributorsCache(cache_path, username)

        self.name: str = ""
        self.stargazers: int = 0
        self.forks: int = 0
        self.total_contributions: int = 0
        self.languages: Dict[str, Dict[str, Any]] = {}
        self.repos: Dict[str, RepoInfo] = {}
        self.lines_changed: Tuple[int, int] = (0, 0)
        self.views: int = 0
        self._contrib_years: List[int] = []
        self.metrics: Dict[str, Any] = {}

    def load(self) -> "Stats":
        """
        Fetch all statistics with minimal GraphQL round-trips and concurrent REST requests.
        """
        started = time.monotonic()
        try:
            self._load_overview()
            self._load_details_concurrently()
        finally:
            if self._owns_client:
                self.client.close()
        self.metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
        return self

    def _load_overview(self) -> None:
        self.stargazers = 0
        self.forks = 0
        self.languages = {}
        self.repos = {}
        self._contrib_years = []

        fetch_owned = True
        fetch_contrib = not self._ignore_forked_repos
        owned_cursor: Optional[str] = None
        contrib_cursor: Optional[str] = None
        first_page = True

        while fetch_owned or fetch_contrib:
            variables: Dict[str, Any] = {}
            if fetch_owned:
                variables["ownedCursor"] = owned_cursor
            if fetch_contrib:
                variables["contribCursor"] = contrib_cursor

            query = Queries.repos_overview(
                fetch_owned=fetch_owned,
                fetch_contrib=fetch_contrib,
                include_contrib_years=first_page,
            )
            raw_results = self.client.query_graphql(query, variables=variables)
            viewer = raw_results.get("data", {}).get("viewer")
            if not isinstance(viewer, dict):
                raise RuntimeError("GitHub GraphQL response did not contain viewer data.")

            if first_page:
                self.name = viewer.get("name") or viewer.get("login") or "No Name"
                self._contrib_years = list(
                    viewer.get("contributionsCollection", {}).get("contributionYears", [])
                )
                first_page = False

            nodes: List[Dict[str, Any]] = []
            if fetch_owned:
                owned_block = viewer.get("repositories") or {}
                nodes.extend(owned_block.get("nodes") or [])
                page_info = owned_block.get("pageInfo") or {}
                fetch_owned = bool(page_info.get("hasNextPage"))
                owned_cursor = page_info.get("endCursor") if fetch_owned else None

            if fetch_contrib:
                contrib_block = viewer.get("repositoriesContributedTo") or {}
                nodes.extend(contrib_block.get("nodes") or [])
                page_info = contrib_block.get("pageInfo") or {}
                fetch_contrib = bool(page_info.get("hasNextPage"))
                contrib_cursor = page_info.get("endCursor") if fetch_contrib else None

            for repo in nodes:
                if not repo:
                    continue
                name = repo.get("nameWithOwner")
                if not name or name in self.repos or name in self._exclude_repos:
                    continue

                self.repos[name] = RepoInfo(
                    name_with_owner=name,
                    is_empty=bool(repo.get("isEmpty", False)),
                    pushed_at=repo.get("pushedAt"),
                )
                self.stargazers += (repo.get("stargazers") or {}).get("totalCount", 0)
                self.forks += repo.get("forkCount", 0)

                for edge in (repo.get("languages") or {}).get("edges") or []:
                    lang_node = edge.get("node") or {}
                    lang_name = lang_node.get("name", "Other")
                    if lang_name.lower() in self._exclude_langs:
                        continue
                    size = edge.get("size", 0)
                    if lang_name in self.languages:
                        self.languages[lang_name]["size"] += size
                        self.languages[lang_name]["occurrences"] += 1
                    else:
                        self.languages[lang_name] = {
                            "size": size,
                            "occurrences": 1,
                            "color": lang_node.get("color"),
                        }

        langs_total = sum(v.get("size", 0) for v in self.languages.values())
        if langs_total > 0:
            for v in self.languages.values():
                v["prop"] = 100.0 * (v.get("size", 0) / langs_total)

    def _fetch_total_contributions(self) -> int:
        if not self._contrib_years:
            return 0
        raw = self.client.query_graphql(Queries.all_contribs(self._contrib_years))
        viewer = raw.get("data", {}).get("viewer") or {}
        total = 0
        for year_data in viewer.values():
            if isinstance(year_data, dict):
                total += (year_data.get("contributionCalendar") or {}).get(
                    "totalContributions", 0
                )
        return total

    def _fetch_repo_views(self, repo_name: str) -> int:
        status, data = self.client.query_rest(f"/repos/{repo_name}/traffic/views")
        if status != 200 or not isinstance(data, dict):
            return 0
        return sum(
            view.get("count", 0)
            for view in data.get("views", [])
            if isinstance(view, dict)
        )

    def _fetch_repo_contributors_once(
        self, repo_name: str
    ) -> Tuple[str, Optional[Tuple[int, int]]]:
        """
        Single non-blocking attempt to fetch contributor line stats for a repo.
        Returns ("ok", (add, del)), ("pending", None) on HTTP 202, or ("skip", (0, 0)).
        """
        status, data = self.client.query_rest(f"/repos/{repo_name}/stats/contributors")
        if status == 202:
            return "pending", None
        if status == 204:
            return "ok", (0, 0)
        if status != 200 or not isinstance(data, list):
            return "skip", (0, 0)

        target_user = self.username.lower()
        additions = 0
        deletions = 0
        for author_obj in data:
            if not isinstance(author_obj, dict):
                continue
            author_dict = author_obj.get("author")
            if not isinstance(author_dict, dict):
                continue
            if str(author_dict.get("login", "")).lower() != target_user:
                continue
            for week in author_obj.get("weeks") or []:
                if isinstance(week, dict):
                    additions += week.get("a", 0)
                    deletions += week.get("d", 0)

        return "ok", (additions, deletions)

    def _load_details_concurrently(self) -> None:
        total_additions = 0
        total_deletions = 0
        new_cache_entries: Dict[str, Dict[str, Any]] = {}

        stale_repos: List[RepoInfo] = []
        cached_count = 0
        empty_count = 0

        for repo in self.repos.values():
            if repo.is_empty:
                empty_count += 1
                continue
            cached = self.cache.get(repo)
            if cached is not None:
                cached_count += 1
                total_additions += cached[0]
                total_deletions += cached[1]
                new_cache_entries[repo.name_with_owner] = {
                    "pushed_at": repo.pushed_at,
                    "additions": cached[0],
                    "deletions": cached[1],
                }
            else:
                stale_repos.append(repo)

        pending_202: List[RepoInfo] = []
        fetched_count = 0
        incomplete_count = 0
        total_views = 0

        with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
            contrib_future = pool.submit(self._fetch_total_contributions)

            view_futures = [
                pool.submit(self._fetch_repo_views, repo_name)
                for repo_name in self.repos
            ]

            contributor_futures = {
                pool.submit(self._fetch_repo_contributors_once, repo.name_with_owner): repo
                for repo in stale_repos
            }

            for fut in as_completed(contributor_futures):
                repo = contributor_futures[fut]
                state, counts = fut.result()
                if state == "pending":
                    pending_202.append(repo)
                elif state == "ok" and counts is not None:
                    fetched_count += 1
                    total_additions += counts[0]
                    total_deletions += counts[1]
                    if repo.pushed_at:
                        new_cache_entries[repo.name_with_owner] = {
                            "pushed_at": repo.pushed_at,
                            "additions": counts[0],
                            "deletions": counts[1],
                        }
                else:
                    # Terminal non-200/204 (e.g. 403/404/422)
                    fetched_count += 1

            # Wave-based retries for any repositories that returned 202 Accepted
            for delay in self._retry_delays:
                if not pending_202:
                    break
                print(
                    f"Waiting {delay:g}s for {len(pending_202)} repo(s) computing stats (HTTP 202)..."
                )
                time.sleep(delay)
                next_pending: List[RepoInfo] = []
                wave_futures = {
                    pool.submit(
                        self._fetch_repo_contributors_once, repo.name_with_owner
                    ): repo
                    for repo in pending_202
                }
                for fut in as_completed(wave_futures):
                    repo = wave_futures[fut]
                    state, counts = fut.result()
                    if state == "pending":
                        next_pending.append(repo)
                    elif state == "ok" and counts is not None:
                        fetched_count += 1
                        total_additions += counts[0]
                        total_deletions += counts[1]
                        if repo.pushed_at:
                            new_cache_entries[repo.name_with_owner] = {
                                "pushed_at": repo.pushed_at,
                                "additions": counts[0],
                                "deletions": counts[1],
                            }
                    else:
                        fetched_count += 1
                pending_202 = next_pending

            # Handle any repos still stuck on 202 after all waves
            for repo in pending_202:
                incomplete_count += 1
                print(
                    f"Timed out waiting for 202 on {repo.name_with_owner}; using previous cache if available."
                )
                fallback = self.cache.get_stale_fallback(repo.name_with_owner)
                if fallback is not None:
                    total_additions += fallback[0]
                    total_deletions += fallback[1]
                    # Keep old pushed_at entry so next run still refreshes it
                    old_entry = self.cache.entries.get(repo.name_with_owner)
                    if old_entry is not None:
                        new_cache_entries[repo.name_with_owner] = old_entry

            for fut in as_completed(view_futures):
                total_views += fut.result()

            self.total_contributions = contrib_future.result()

        self.views = total_views
        self.lines_changed = (total_additions, total_deletions)
        self.cache.save(new_cache_entries)
        self.metrics.update(
            {
                "repos_total": len(self.repos),
                "contributors_cached": cached_count,
                "contributors_fetched": fetched_count,
                "contributors_empty": empty_count,
                "contributors_incomplete": incomplete_count,
                "cache_updated": self.cache.updated,
                "cache_hash": self.cache.content_hash,
            }
        )

    def to_str(self) -> str:
        formatted_languages = "\n  - ".join(
            f"{k}: {v.get('prop', 0.0):0.4f}%" for k, v in self.languages.items()
        )
        return (
            f"Name: {self.name}\n"
            f"Stargazers: {self.stargazers:,}\n"
            f"Forks: {self.forks:,}\n"
            f"All-time contributions: {self.total_contributions:,}\n"
            f"Repositories with contributions: {len(self.repos)}\n"
            f"Lines of code added: {self.lines_changed[0]:,}\n"
            f"Lines of code deleted: {self.lines_changed[1]:,}\n"
            f"Lines of code changed: {self.lines_changed[0] + self.lines_changed[1]:,}\n"
            f"Project page views: {self.views:,}\n"
            f"Languages:\n"
            f"  - {formatted_languages}"
        )


def main() -> None:
    access_token = os.getenv("ACCESS_TOKEN")
    user = os.getenv("GITHUB_ACTOR")
    if not access_token or not user:
        raise RuntimeError(
            "ACCESS_TOKEN and GITHUB_ACTOR environment variables cannot be empty!"
        )
    s = Stats(
        user,
        access_token,
        cache_path=os.getenv("STATS_CACHE_PATH"),
    ).load()
    print(s.to_str())


if __name__ == "__main__":
    main()
