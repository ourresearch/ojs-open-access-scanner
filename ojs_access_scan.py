#!/usr/bin/env python3
import asyncio
import csv
import httpx
import os
import random
import sys
import time
from urllib.parse import urlparse, urljoin
from bs4 import BeautifulSoup
from datetime import datetime

# --- CONFIG ---
INPUT_CSV  = sys.argv[1] if len(sys.argv) > 1 else "journals.csv"  # columns: issn,homepage_url
OUT_MAIN   = "ojs_oa.csv"                 # issn,current_issue_url,is_oa
OUT_DIAG   = "ojs_oa_diagnostics.csv"     # extra debug info
PROGRESS_FILE = "ojs_progress.txt"        # track progress
MAX_BYTES  = 262_144                      # read up to 256KB per page
GLOBAL_CONCURRENCY = 10                   # ultra-conservative due to severe timeout issues
PER_HOST_CONCURRENCY = 1
RETRIES    = 3
SAVE_INTERVAL = 25                        # save results every N completions

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en;q=0.7",
}

def detect_access(html_bytes: bytes):
    """Return ('false'|'true'|None) for (toll-access)|(open-access)|(unknown)."""
    try:
        # Parse HTML with BeautifulSoup
        soup = BeautifulSoup(html_bytes, 'html.parser')
        
        # Find all links that contain "/article/view/" in href - these are article links
        all_links = soup.find_all('a', href=True)
        article_links = [link for link in all_links if '/article/view/' in link['href']]
        
        if not article_links:
            return None  # unknown - no article links found
        
        # Check each article link for toll-access indicators
        for article_link in article_links:
            if _has_toll_access_indicators(article_link):
                return "false"  # toll-access
        
        # If we found article links but none have toll-access indicators, it's open-access
        return "true"  # open-access
        
    except Exception:
        # Fallback if BeautifulSoup parsing fails
        return None

def _has_toll_access_indicators(link):
    """Check if a link has toll-access indicators in classes, attributes, or text content."""
    toll_keywords = ['subscription', 'restricted']
    
    def check_element(element):
        # Check element's classes
        classes = ' '.join(element.get('class', [])).lower()
        if any(keyword in classes for keyword in toll_keywords):
            return True
            
        # Check all attributes
        for attr_name, attr_value in element.attrs.items():
            if isinstance(attr_value, str):
                if any(keyword in attr_value.lower() for keyword in toll_keywords):
                    return True
            elif isinstance(attr_value, list):
                for val in attr_value:
                    if isinstance(val, str) and any(keyword in val.lower() for keyword in toll_keywords):
                        return True
        
        # Check text content
        if element.get_text():
            text_content = element.get_text().lower()
            if any(keyword in text_content for keyword in toll_keywords):
                return True
                
        return False
    
    # Check the link itself
    if check_element(link):
        return True
    
    # Check all child elements
    for child in link.find_all():
        if check_element(child):
            return True
            
    return False


class PerHostLimiter:
    def __init__(self, per_host=4):
        self.per_host = per_host
        self._locks = {}

    async def __aenter__(self):  # no-op to allow "async with limiter(host):"
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def lock(self, host):
        if host not in self._locks:
            self._locks[host] = asyncio.Semaphore(self.per_host)
        return self._locks[host]

async def fetch_first_bytes(client: httpx.AsyncClient, url: str):
    t0 = time.perf_counter()
    status = None
    final_url = None
    total = 0
    buf = bytearray()
    try:
        # Use longer timeout for DNS resolution issues
        timeout = httpx.Timeout(20.0, connect=10.0)
        async with client.stream("GET", url, headers=HEADERS, follow_redirects=True, timeout=timeout) as r:
            status = r.status_code
            final_url = str(r.url)
            async for chunk in r.aiter_bytes():
                buf += chunk
                total += len(chunk)
                if total >= MAX_BYTES:
                    break
    except httpx.TimeoutException:
        return {"ok": False, "status": "timeout", "final_url": final_url, "elapsed_ms": int((time.perf_counter()-t0)*1000), "bytes": total, "html": b""}
    except httpx.ConnectError as e:
        # Special handling for DNS/connection errors
        error_details = f"connect_error:{type(e).__name__}:{str(e)[:100]}"
        return {"ok": False, "status": error_details, "final_url": final_url, "elapsed_ms": int((time.perf_counter()-t0)*1000), "bytes": total, "html": b""}
    except httpx.RequestError as e:
        error_details = f"request_error:{type(e).__name__}:{str(e)[:100]}"
        return {"ok": False, "status": error_details, "final_url": final_url, "elapsed_ms": int((time.perf_counter()-t0)*1000), "bytes": total, "html": b""}
    elapsed = int((time.perf_counter()-t0)*1000)
    return {"ok": True, "status": status, "final_url": final_url, "elapsed_ms": elapsed, "bytes": total, "html": bytes(buf)}

async def check_one(client, limiter, global_sem, issn: str, home: str):
    # Normalize URL a bit
    if not home.lower().startswith(("http://", "https://")):
        home = "http://" + home  # follow_redirects will upgrade if needed

    host = urlparse(home).hostname or "unknown"
    # Only check /issue/current since articles/PDFs are more likely to be there
    # Ensure proper URL joining by adding trailing slash before relative path
    url = urljoin(home.rstrip('/') + "/", "issue/current")
    
    for attempt in range(1, RETRIES + 1):
        async with global_sem, limiter.lock(host):
            res = await fetch_first_bytes(client, url)
        
        if res["ok"]:
            # Success - process the response
            break
        
        # Failed - check if we should retry
        if attempt < RETRIES:
            # For DNS errors, use longer backoff to give resolver time
            if "nodename nor servname" in res['status'] or "connect_error" in res['status']:
                backoff_time = (3 ** attempt) + random.random() * 2.0  # 3s, 9s, 27s + jitter
            else:
                backoff_time = (2 ** (attempt - 1)) + random.random() * 0.5  # Regular backoff
            print(f"🔄 Retry {attempt}/{RETRIES} for {host} in {backoff_time:.1f}s: {res['status'][:50]}")
            await asyncio.sleep(backoff_time)
        else:
            # Give up after all retries
            print(f"❌ Failed {RETRIES} attempts for {host}: {res['status'][:50]}")
            diag = {
                "issn": issn, "current_issue_url": home, "checked_url": url,
                "status": res["status"], "final_url": res["final_url"],
                "elapsed_ms": res["elapsed_ms"], "bytes_checked": res["bytes"],
                "matched": "", "on_current_page": True, "error": f"failed_{RETRIES}_attempts:{res['status']}"
            }
            return {"main": {"issn": issn, "current_issue_url": url, "is_oa": "unknown"}, "diag": diag}

    # Got a successful response; detect access
    html = res["html"]
    status = res["status"]
    classification = detect_access(html)
    matched = "PDF galley found (restricted)" if classification == "false" else ("PDF galley found (open)" if classification == "true" else "")
    diag = {
        "issn": issn, "current_issue_url": home, "checked_url": url,
        "status": status, "final_url": res["final_url"],
        "elapsed_ms": res["elapsed_ms"], "bytes_checked": res["bytes"],
        "matched": matched, "on_current_page": True, "error": ""
    }
    if classification is not None:
        return {"main": {"issn": issn, "current_issue_url": url, "is_oa": classification}, "diag": diag}

    # No definitive classification found
    return {"main": {"issn": issn, "current_issue_url": url, "is_oa": "unknown"},
            "diag": {"issn": issn, "current_issue_url": home, "checked_url": url, "status": "no_badge",
                     "final_url": "", "elapsed_ms": 0, "bytes_checked": 0, "matched": "", "on_current_page": True, "error": ""}}

def load_existing_results():
    """Load already processed ISSNs to avoid reprocessing"""
    processed = set()
    results_main = []
    results_diag = []
    
    # Load main results
    if os.path.exists(OUT_MAIN):
        with open(OUT_MAIN, newline="", encoding="utf-8") as f:
            rdr = csv.DictReader(f)
            for row in rdr:
                processed.add(row["issn"])
                results_main.append(row)
    
    # Load diagnostic results
    if os.path.exists(OUT_DIAG):
        with open(OUT_DIAG, newline="", encoding="utf-8") as f:
            rdr = csv.DictReader(f)
            for row in rdr:
                results_diag.append(row)
    
    return processed, results_main, results_diag

def save_results(results_main, results_diag):
    """Save results to CSV files"""
    with open(OUT_MAIN, "w", newline="", encoding="utf-8") as f:
        if results_main:
            w = csv.DictWriter(f, fieldnames=["issn", "current_issue_url", "is_oa"])
            w.writeheader()
            w.writerows(results_main)
    
    with open(OUT_DIAG, "w", newline="", encoding="utf-8") as f:
        if results_diag:
            w = csv.DictWriter(f, fieldnames=["issn","current_issue_url","checked_url","status","final_url","elapsed_ms","bytes_checked","matched","on_current_page","error"])
            w.writeheader()
            w.writerows(results_diag)

def save_progress(completed, total, start_time):
    """Save progress info"""
    elapsed = time.time() - start_time
    rate = completed / elapsed if elapsed > 0 else 0
    eta_seconds = (total - completed) / rate if rate > 0 else 0
    
    with open(PROGRESS_FILE, "w") as f:
        f.write(f"Completed: {completed}/{total} ({completed/total*100:.1f}%)\n")
        f.write(f"Rate: {rate:.1f} journals/sec\n")
        f.write(f"Elapsed: {elapsed/60:.1f} minutes\n")
        f.write(f"ETA: {eta_seconds/60:.1f} minutes\n")
        f.write(f"Started: {datetime.fromtimestamp(start_time)}\n")

async def main():
    print("🚀 Starting OJS Access Scanner...")
    start_time = time.time()
    
    # Load existing results
    processed_issns, results_main, results_diag = load_existing_results()
    print(f"📂 Found {len(processed_issns)} already processed journals")
    
    # Load input data
    rows = []
    with open(INPUT_CSV, newline="", encoding="utf-8") as f:
        rdr = csv.DictReader(f)
        for r in rdr:
            issn = r["issn"].strip()
            if issn not in processed_issns:
                rows.append((issn, r["homepage_url"].strip()))
    
    total_journals = len(rows) + len(processed_issns)
    print(f"📊 Total journals: {total_journals}")
    print(f"✅ Already completed: {len(processed_issns)}")
    print(f"⏳ Remaining to process: {len(rows)}")
    
    if not rows:
        print("🎉 All journals already processed!")
        return

    limits = PerHostLimiter(PER_HOST_CONCURRENCY)
    global_sem = asyncio.Semaphore(GLOBAL_CONCURRENCY)
    
    # Progress tracking
    completed_count = len(processed_issns)
    save_counter = 0
    
    print(f"\n🔄 Starting batch processing with {GLOBAL_CONCURRENCY} concurrent connections...")
    save_progress(completed_count, total_journals, start_time)
    
    # Disable HTTP/2 and use conservative connection limits to reduce DNS issues
    http_limits = httpx.Limits(max_keepalive_connections=100, max_connections=500, keepalive_expiry=30.0)
    async with httpx.AsyncClient(http2=False, limits=http_limits, verify=False) as client:
        tasks = [check_one(client, limits, global_sem, issn, url) for issn, url in rows]
        
        for coro in asyncio.as_completed(tasks):
            try:
                r = await coro
                results_main.append(r["main"])
                results_diag.append(r["diag"])
                
                completed_count += 1
                save_counter += 1
                
                # Print progress every 50 completions
                if completed_count % 50 == 0:
                    elapsed = time.time() - start_time
                    rate = completed_count / elapsed if elapsed > 0 else 0
                    percent = (completed_count / total_journals) * 100
                    eta_minutes = ((total_journals - completed_count) / rate / 60) if rate > 0 else 0
                    print(f"⚡ Progress: {completed_count}/{total_journals} ({percent:.1f}%) | Rate: {rate:.1f}/sec | ETA: {eta_minutes:.1f}min")
                
                # Save interim results periodically
                if save_counter >= SAVE_INTERVAL:
                    save_results(results_main, results_diag)
                    save_progress(completed_count, total_journals, start_time)
                    save_counter = 0
                    print(f"💾 Saved interim results ({completed_count} completed)")
                    
            except Exception as e:
                print(f"❌ Task failed with exception: {e}")
                continue

    # Final save
    save_results(results_main, results_diag)
    save_progress(completed_count, total_journals, start_time)
    
    final_elapsed = time.time() - start_time
    print(f"\n🎉 Scraping completed!")
    print(f"📊 Total processed: {completed_count}/{total_journals}")
    print(f"⏱️  Total time: {final_elapsed/60:.1f} minutes")
    print(f"🚀 Average rate: {completed_count/final_elapsed:.1f} journals/sec")
    print(f"💾 Results saved to: {OUT_MAIN} and {OUT_DIAG}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass