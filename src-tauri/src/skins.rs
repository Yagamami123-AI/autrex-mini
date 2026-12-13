//! Skin files: downloaded from the LeagueSkins library (github.com/Alban1911/LeagueSkins)
//! and kept in a local cache, checked against the library's manifest so a skin
//! rebuilt for a new game patch is downloaded again.

use serde::Deserialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

const REPO: &str = "Alban1911/LeagueSkins";
/// GitHub's raw host is often unreachable in mainland China, so the domestic
/// mirrors below are tried first; GitHub itself is the last resort.
/// The `ghproxy`-style mirrors take the full raw URL after their host.
const PROXY_MIRRORS: [&str; 3] = ["https://ghfast.top", "https://gh-proxy.com", "https://ghproxy.net"];
/// jsDelivr serves the same repository through several CDN hosts; in mainland
/// China which of them answers changes from network to network.
const CDN_MIRRORS: [&str; 3] = ["https://cdn.jsdelivr.net", "https://gcore.jsdelivr.net", "https://fastly.jsdelivr.net"];

/// Every URL a file of the library can be fetched from.
/// `branch` is the repository branch the file lives on, `path` its path in it.
fn urls(branch: &str, path: &str) -> Vec<String> {
    let raw = format!("https://raw.githubusercontent.com/{REPO}/{branch}/{path}");
    let mut urls: Vec<String> = PROXY_MIRRORS.iter().map(|m| format!("{m}/{raw}")).collect();
    urls.extend(CDN_MIRRORS.iter().map(|m| format!("{m}/gh/{REPO}@{branch}/{path}")));
    urls.push(raw);
    urls
}

/// Zip archives start with "PK".
fn is_zip(bytes: &[u8]) -> bool {
    bytes.len() > 4 && bytes.starts_with(b"PK")
}

fn is_json(bytes: &[u8]) -> bool {
    bytes.iter().find(|c| !c.is_ascii_whitespace()) == Some(&b'{')
}

#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct SkinPick {
    pub champion_id: i64,
    pub skin_id: i64,
    #[serde(default)]
    pub chroma_id: Option<i64>,
    #[serde(default)]
    pub name: String,
}

impl SkinPick {
    /// The file's path in the library: skins/<champion>/<skin>/<skin>.fantome,
    /// a chroma's under its skin.
    pub fn repo_path(&self) -> String {
        let champ = if self.skin_id >= 1000 { self.skin_id / 1000 } else { self.champion_id };
        match self.chroma_id.filter(|c| *c > 0) {
            Some(c) => format!("skins/{champ}/{}/{c}/{c}.fantome", self.skin_id),
            None => format!("skins/{champ}/{}/{}.fantome", self.skin_id, self.skin_id),
        }
    }
}

type Manifest = HashMap<String, (String, u64)>;

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("autrex-mini")
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .build()
        .unwrap_or_default()
}

async fn manifest() -> Option<Arc<Manifest>> {
    static CACHE: tokio::sync::Mutex<Option<(Instant, Arc<Manifest>)>> = tokio::sync::Mutex::const_new(None);
    let mut c = CACHE.lock().await;
    if let Some((at, m)) = c.as_ref() {
        if at.elapsed() < Duration::from_secs(20 * 60) {
            return Some(m.clone());
        }
    }
    let bytes = fetch(&urls("manifest", "manifest.json"), is_json).await.ok()?;
    let v: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    if v.get("version").and_then(|x| x.as_u64()) != Some(1) {
        return None;
    }
    let mut m = Manifest::new();
    for f in v.get("files")?.as_array()? {
        if let (Some(p), Some(sha), Some(size)) = (f.get(0).and_then(|x| x.as_str()), f.get(1).and_then(|x| x.as_str()), f.get(2).and_then(|x| x.as_u64())) {
            m.insert(p.to_string(), (sha.to_lowercase(), size));
        }
    }
    let m = Arc::new(m);
    *c = Some((Instant::now(), m.clone()));
    Some(m)
}

fn git_blob_sha1(bytes: &[u8]) -> String {
    use sha1::{Digest, Sha1};
    let mut h = Sha1::new();
    h.update(format!("blob {}\0", bytes.len()).as_bytes());
    h.update(bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// How long one mirror gets to answer and deliver the file. A mirror that is
/// blocked or overloaded then costs seconds, not minutes.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(45);

/// Downloads the file from the first mirror that has it. All of them are asked
/// at once: in mainland China some are blocked and some slow, so waiting for
/// them one by one makes the whole download as slow as the worst mirror.
async fn fetch(urls: &[String], ok: impl Fn(&[u8]) -> bool) -> Result<Vec<u8>, String> {
    let client = http();
    let mut jobs = tokio::task::JoinSet::new();
    for url in urls {
        let (url, client) = (url.clone(), client.clone());
        jobs.spawn(async move {
            let sent = client.get(url.as_str()).timeout(ATTEMPT_TIMEOUT).send().await;
            (url, sent)
        });
    }
    let mut missing = false;
    let mut last = "no mirror could be reached".to_string();
    while let Some(done) = jobs.join_next().await {
        let bytes = match done {
            Ok((_, Ok(r))) if r.status().is_success() => {
                let expected = r.content_length();
                match r.bytes().await {
                    // A cut-off transfer must not pass for the file
                    Ok(b) if expected.map_or(true, |n| n == b.len() as u64) => b,
                    Ok(_) => {
                        last = "a mirror answered with a cut-off file".into();
                        continue;
                    }
                    Err(e) => {
                        last = e.to_string();
                        continue;
                    }
                }
            }
            // A mirror may answer 404 for a file it failed to fetch, so remember it
            // and keep trying; only when nothing else works is it the verdict.
            Ok((_, Ok(r))) if r.status().as_u16() == 404 => {
                missing = true;
                continue;
            }
            Ok((_, Ok(r))) => {
                last = format!("HTTP {}", r.status().as_u16());
                continue;
            }
            Ok((_, Err(e))) => {
                last = e.to_string();
                continue;
            }
            Err(e) => {
                last = e.to_string();
                continue;
            }
        };
        if ok(&bytes) {
            jobs.abort_all();
            return Ok(bytes.to_vec());
        }
        last = "a mirror answered with a broken file".into();
    }
    Err(if missing { "this skin is not in the library".into() } else { last })
}

/// The skin's file on disk: from the cache when it is the library's current one, else downloaded.
pub async fn download(pick: &SkinPick) -> Result<PathBuf, String> {
    let rel = pick.repo_path();
    let path = crate::platform::mini_dir().ok_or("no data folder")?.join("cache").join(rel.replace('/', std::path::MAIN_SEPARATOR_STR));
    let want = manifest().await.and_then(|m| m.get(&rel).cloned());
    if let Ok(bytes) = std::fs::read(&path) {
        let current = match &want {
            Some((sha, _)) => git_blob_sha1(&bytes) == *sha,
            None => !bytes.is_empty(), // offline: use what we have
        };
        if current {
            return Ok(path);
        }
    }
    // A skin package is a zip; a server that answers with an error page or a
    // cut-off file must not be written to the cache as if it were the skin.
    // The file also has to be the one the manifest names (the mirror can lag
    // behind GitHub after a game patch).
    let matches = |b: &[u8]| want.as_ref().map_or(true, |(sha, _)| git_blob_sha1(b) == *sha);
    let candidates = urls("main", &rel);
    let bytes = match fetch(&candidates, |b| is_zip(b) && matches(b)).await {
        Ok(b) => b,
        Err(e) if e == "this skin is not in the library" => return Err(e),
        // No mirror has the file the manifest names: take any zip, a mirror may
        // simply be a patch behind
        Err(_) => fetch(&candidates, is_zip)
            .await
            .map_err(|_| "the downloaded file was broken: try again in a moment".to_string())?,
    };
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension("part");
    std::fs::write(&tmp, &bytes).and_then(|_| std::fs::rename(&tmp, &path)).map_err(|e| e.to_string())?;
    Ok(path)
}
