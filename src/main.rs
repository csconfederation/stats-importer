use std::{
    env,
    fs::{self},
    path::{Path, PathBuf},
};

use anyhow::{anyhow, Result};
use clap::{Parser, Subcommand};
use regex::Regex;
use serde::Serialize;
use sqlx::{FromRow, PgPool};

mod backfill;
mod forfeit;
mod stats_demos;
mod stats_ids;

#[derive(Parser, Debug, Clone)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,

    /// demos directory
    #[arg(short, long)]
    directory: Option<String>,

    /// override tier (optional)
    #[arg(short, long)]
    tier: Option<String>,

    /// override season (optional)
    #[arg(short, long)]
    season: Option<u8>,

    /// override match_day (optional)
    #[arg(short, long)]
    match_day: Option<String>,

    /// fix core match stats scores (optional)
    #[arg(long)]
    fix_core_scores: Option<bool>,

    /// fix demo team names (optional)
    #[arg(long)]
    fix_team_names: Option<bool>,

    /// Treat legacy single-file imports as combine/FA Colo matches.
    #[arg(long, conflicts_with = "league")]
    combine: bool,

    /// Treat legacy single-file imports as league matches.
    #[arg(long, conflicts_with = "combine")]
    league: bool,
}

#[derive(Subcommand, Debug, Clone)]
enum Command {
    /// Inventory or repair historical round-player stats for one Core season.
    Backfill(backfill::BackfillArgs),
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    let args = Args::parse();
    if let Some(Command::Backfill(backfill_args)) = &args.command {
        if let Err(error) = backfill::run(backfill_args.clone()).await {
            eprintln!("backfill failed: {error:#}");
            std::process::exit(1);
        }
        return;
    }

    let Some(directory) = &args.directory else {
        eprintln!(
            "--directory is required for legacy import mode (or use the backfill subcommand)"
        );
        std::process::exit(2);
    };
    let dir = Path::new(directory);
    if !dir.is_dir() {
        println!("'{}' is not a directory", directory);
        return;
    }
    println!("Importing from {:?}", dir.as_os_str());
    let mut paths = Vec::new();
    for entry in dir.read_dir().expect("read_dir call failed") {
        if let Ok(entry) = entry {
            if entry.path().is_dir() {
                continue;
            }
            paths.push(entry.path());
        }
    }
    println!("Found {} .dem files", paths.len());

    let pool = PgPool::connect(&env::var("DATABASE_URL").expect("missing DATABASE_URL"))
        .await
        .unwrap();
    fs::create_dir_all(format!("{}/_completed", dir.as_os_str().to_str().unwrap())).unwrap();
    fs::create_dir_all(format!("{}/_skipped", dir.as_os_str().to_str().unwrap())).unwrap();
    for path in paths {
        let filename = &path.file_name().unwrap().to_str().unwrap();
        println!("Processing {}...", &filename);
        match handle_file(filename, &path, args.clone(), &pool).await {
            Ok(filename) => {
                let exsiting = dir.join(&filename);
                let p = dir.join("_completed").join(&filename);
                println!("moving to: {}", p.display());
                fs::rename(&exsiting, p).unwrap();
                println!("Processed {} successfully", filename);
            }
            Err(err) => {
                println!("Skipping {}, error: {}", filename, err);
                let filename = filename.replace(".zip", "");
                let p = dir.join("_skipped").join(&filename);
                let exsiting = dir.join(&filename);
                println!("moving to: {}", p.display());
                fs::rename(&exsiting, p).unwrap();
            }
        }
    }
}

async fn handle_file(filename: &str, path: &PathBuf, args: Args, pool: &PgPool) -> Result<String> {
    let match_id_re = Regex::new(r"-mid([0-9]*)-").expect("regex is busted");
    let match_info: MatchInfo = match match_id_re.captures(filename) {
        Some(captures) => {
            let mid = captures.get(0).unwrap().as_str();
            let id = mid.replace("-", "").replace("mid", "").parse::<i64>()?;
            get_core_match(id, pool, filename, &args).await?
        }
        None => {
            println!("Cannot parse match id from filename, using args...");
            let is_combine = legacy_file_is_combine(&args, filename);
            let Some(season) = args.season else {
                return Err(anyhow!("--season arg not provided, skipping..."));
            };
            let tier = if is_combine {
                None
            } else {
                Some(
                    args.tier
                        .ok_or_else(|| anyhow!("--tier arg not provided, skipping..."))?,
                )
            };
            let Some(match_day) = args.match_day else {
                return Err(anyhow!("--match_day arg not provided, skipping..."));
            };
            MatchInfo {
                match_id: filename.to_string(),
                tier,
                season: i32::from(season),
                match_day,
                is_series: false,
                core_regulation_id: None,
                match_date: None,
                match_type: if is_combine {
                    "Combine".to_owned()
                } else {
                    "Regulation".to_owned()
                },
            }
        }
    };

    let file_path = String::from(path.as_path().to_str().unwrap());
    let req_root_dir = env::var("REQUEST_ROOT_DIR");
    let req_path = match req_root_dir {
        Ok(root_dir) => format!("{}/{}", root_dir, filename),
        Err(_) => file_path,
    };

    let client = reqwest::Client::new();
    let stats_url = env::var("STATS_API_URL").expect("STATS_API_URL expected");
    let mut core_map_number = core_map_number(filename, match_info.is_series)?;
    if let Some(core_id) = match_info.core_regulation_id {
        let guard = forfeit::fetch_match_guard(pool, core_id).await?;
        if match_info.is_series {
            let entries = stats_demos::fetch(pool, core_id).await?;
            core_map_number = stats_demos::resolve_core_map_number(
                filename,
                Some(core_map_number),
                entries.as_deref().unwrap_or_default(),
                &guard,
            )
            .map_err(|error| anyhow!("ambiguous_map: Core match {core_id}: {error}"))?;
        }
        if let Some(reason) = direct_import_skip(&guard, core_map_number) {
            return Err(anyhow!(
                "skipped_forfeit: Core match {core_id} map {core_map_number}: {}",
                reason.describe()
            ));
        }
        if match_info.is_series {
            let existing = stats_ids::fetch(&client, &stats_url, core_id).await?;
            directory_rekey_check(core_id, &existing, &guard, core_map_number)?;
        }
    }
    let map_num_str = if match_info.is_series {
        format!("_{}", core_map_number - 1)
    } else {
        String::new()
    };
    let body = StatsRequestBody {
        path: req_path,
        match_id: format!("{}{}", match_info.match_id, map_num_str),
        season: match_info.season,
        tier: match_info.tier,
        match_day: match_info.match_day,
        match_type: match_info.match_type,
        match_date: match_info.match_date,
        fix_core_scores: args.fix_core_scores.unwrap_or(false),
        fix_team_names: args.fix_team_names.unwrap_or(false),
    };
    let url = format!("{stats_url}/api/add-match");
    let token = env::var("STATS_REPAIR_TOKEN").expect("STATS_REPAIR_TOKEN expected");
    let resp = client
        .post(url)
        .bearer_auth(token)
        .json(&body)
        .send()
        .await?;
    if resp.status() != 200 {
        return Err(anyhow!("{}", resp.status()));
    }
    let filename = filename.replace(".dem", "").replace(".zip", "");
    Ok(String::from(format!("{}.dem", &filename)))
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct StatsRequestBody {
    path: String,
    match_id: String,
    season: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    tier: Option<String>,
    match_day: String,
    match_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    match_date: Option<String>,
    fix_core_scores: bool,
    fix_team_names: bool,
}
#[derive(Debug, Clone)]
struct MatchInfo {
    match_id: String,
    season: i32,
    // None for Combine/FA Colo (#705); Stats takes no tier for them.
    tier: Option<String>,
    match_day: String,
    is_series: bool,
    // Core id of a regulation match; the forfeit/void guard only applies to these.
    core_regulation_id: Option<i64>,
    match_date: Option<String>,
    match_type: String,
}

#[derive(Debug, FromRow, Clone)]
struct CoreMatch {
    id: i64,
    match_type: String,
    is_playoff: bool,
    is_bo3: bool,
    season: i32,
    tier: Option<String>,
    match_day: Option<String>,
    match_date: Option<String>,
    demo_url: Option<String>,
}

async fn get_core_match(id: i64, pool: &PgPool, filename: &str, args: &Args) -> Result<MatchInfo> {
    // Legacy Combine ids (pre-merge filenames) can equal a regulation id, so both rows can match.
    let candidates = sqlx::query_as::<_, CoreMatch>(
        r#"
        select mm.id,
               mm.match_type,
               mm.is_playoff,
               mm.is_bo3,
               ls.number as season,
               case when mm.match_type = 'REGULATION' then ht_tier.name else mm_tier.name end as tier,
               lm.number as match_day,
               to_char(case when mm.match_type = 'REGULATION'
                            then coalesce(mm.completed_at, mm.scheduled_date)
                            when mm.match_type in ('COMBINE', 'FA_COLO')
                            then coalesce(mm.game_finished_at, mm.scheduled_date)
                            else mm.scheduled_date
                       end AT TIME ZONE 'UTC',
                       'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as match_date,
               mm.demo_url
            from matches_matches mm
                join leagues_seasons ls on ls.id = mm.season_id
                left join leagues_matchday lm on lm.id = mm.match_day_id
                left join teams_teams ht on ht.id = mm.home_id
                left join players_tiers ht_tier on ht_tier.id = ht.tier_id
                left join players_tiers mm_tier on mm_tier.id = mm.tier_id
        where mm.id = $1 or mm.legacy_combine_id = $1;
    "#,
    )
    .bind(id)
    .fetch_all(pool)
    .await?;

    let (league, combine) = split_candidates(id, &candidates)?;
    let selected = match select_match_source(id, league, combine, filename, args)? {
        MatchSource::League => league.expect("selected league match must exist"),
        MatchSource::Combine => combine.expect("selected combine match must exist"),
    };
    match_info(selected)
}

/// Core's 1-based `map_number` for a file. A series filename carries Stats'
/// zero-based map index (`-mid9001-1_…` is map 2); a BO1 is always map 1.
fn core_map_number(filename: &str, is_series: bool) -> Result<i32> {
    if !is_series {
        return Ok(1);
    }
    let map_number_re = Regex::new(r"-mid[0-9]*-([0-9]+)(?:[^0-9]|$)").expect("regex is busted");
    let captures = map_number_re
        .captures(filename)
        .ok_or_else(|| anyhow!("cannot parse series map number from filename, skipping..."))?;
    let index = captures
        .get(1)
        .unwrap()
        .as_str()
        .parse::<i32>()
        .map_err(|_| anyhow!("series map number overflows i32"))?;
    index
        .checked_add(1)
        .ok_or_else(|| anyhow!("series map number overflows i32"))
}

/// Why a `--directory` file's map must not import played stats (map-scoped, so
/// a BO3's other maps still import).
fn direct_import_skip(
    guard: &forfeit::MapGuard,
    core_map_number: i32,
) -> Option<forfeit::SkipReason> {
    guard.skip_reason(core_map_number)
}

/// A series file writes `{id}_{map - 1}`; a legacy positional id for another
/// map would survive beside it as a duplicate, or be overwritten at that key.
fn directory_rekey_check(
    core_id: i64,
    existing: &[stats_ids::StatsMatch],
    guard: &forfeit::MapGuard,
    core_map_number: i32,
) -> Result<()> {
    let stale = stats_ids::stale(core_id, existing, guard, Some(core_map_number));
    if stale.is_empty() {
        return Ok(());
    }
    Err(anyhow!(
        "legacy_rekey_required: Core match {core_id}: Stats holds {stale:?} that don't match \
         Core's maps; rekey them before importing map {core_map_number}"
    ))
}

fn is_combine_type(match_type: &str) -> bool {
    matches!(match_type, "COMBINE" | "FA_COLO")
}

/// Splits the lookup rows into the non-Combine row and the Combine/FA Colo row.
fn split_candidates(
    id: i64,
    candidates: &[CoreMatch],
) -> Result<(Option<&CoreMatch>, Option<&CoreMatch>)> {
    let (combines, others): (Vec<_>, Vec<_>) = candidates
        .iter()
        .partition(|row| is_combine_type(&row.match_type));
    if combines.len() > 1 || others.len() > 1 {
        return Err(anyhow!(
            "Core match id {id} is ambiguous: {} Combine and {} other rows",
            combines.len(),
            others.len()
        ));
    }
    Ok((others.first().copied(), combines.first().copied()))
}

fn stats_match_type(match_type: &str, is_playoff: bool) -> Result<&'static str> {
    match match_type {
        "REGULATION" if is_playoff => Ok("Playoff"),
        "REGULATION" => Ok("Regulation"),
        "COMBINE" => Ok("Combine"),
        "FA_COLO" => Ok("FAColo"),
        other => Err(anyhow!(
            "Core match type {other} is not imported into Stats"
        )),
    }
}

fn match_info(row: &CoreMatch) -> Result<MatchInfo> {
    let id = row.id;
    let match_type = stats_match_type(&row.match_type, row.is_playoff)
        .map_err(|error| anyhow!("Core match {id}: {error}"))?;
    let tier = if is_combine_type(&row.match_type) {
        None
    } else {
        Some(
            row.tier
                .clone()
                .ok_or_else(|| anyhow!("Core match {id} has no tier"))?,
        )
    };
    let match_day = if is_combine_type(&row.match_type) {
        String::new()
    } else {
        row.match_day
            .clone()
            .ok_or_else(|| anyhow!("Core match {id} has no match day"))?
    };
    Ok(MatchInfo {
        match_id: id.to_string(),
        season: row.season,
        tier,
        match_day,
        is_series: row.is_bo3,
        core_regulation_id: (!is_combine_type(&row.match_type)).then_some(row.id),
        match_date: row.match_date.clone(),
        match_type: match_type.to_owned(),
    })
}

#[derive(Debug, PartialEq, Eq)]
enum MatchSource {
    League,
    Combine,
}

fn select_match_source(
    id: i64,
    league: Option<&CoreMatch>,
    combine: Option<&CoreMatch>,
    filename: &str,
    args: &Args,
) -> Result<MatchSource> {
    if args.league {
        return league
            .map(|_| MatchSource::League)
            .ok_or_else(|| anyhow!("Core league match id {id} was not found"));
    }
    if args.combine {
        return combine
            .map(|_| MatchSource::Combine)
            .ok_or_else(|| anyhow!("Core combine match id {id} was not found"));
    }

    match (league, combine) {
        (Some(_), None) => Ok(MatchSource::League),
        (None, None) => Err(anyhow!("Core match id {id} was not found")),
        (None, Some(combine)) => {
            // A post-merge Combine id is unique; only a legacy id hit needs filename evidence.
            if combine.id == id
                || demo_url_matches_filename(combine.demo_url.as_deref(), filename)
                || filename_indicates_combine(filename)
            {
                Ok(MatchSource::Combine)
            } else {
                Err(anyhow!(
                    "Core match id {id} was not found as a league match; use --combine to select the colliding combine/FA Colo row"
                ))
            }
        }
        (Some(league), Some(combine)) => {
            let league_matches = demo_url_matches_filename(league.demo_url.as_deref(), filename);
            let combine_matches = demo_url_matches_filename(combine.demo_url.as_deref(), filename);
            match (league_matches, combine_matches) {
                (true, false) => Ok(MatchSource::League),
                (false, true) => Ok(MatchSource::Combine),
                _ if filename_indicates_combine(filename) => Ok(MatchSource::Combine),
                _ => Ok(MatchSource::League),
            }
        }
    }
}

fn demo_url_matches_filename(demo_url: Option<&str>, filename: &str) -> bool {
    let filename = stats_demos::normalized_demo_basename(filename);
    demo_url
        .map(stats_demos::normalized_demo_basename)
        .is_some_and(|name| name == filename)
}

fn filename_indicates_combine(filename: &str) -> bool {
    let filename = filename.to_ascii_lowercase();
    filename.contains("combine") || filename.contains("fa-colo") || filename.contains("fa_colo")
}

fn legacy_file_is_combine(args: &Args, filename: &str) -> bool {
    args.combine || (!args.league && filename_indicates_combine(filename))
}

#[cfg(test)]
mod tests {
    use crate::stats_demos::resolve_core_map_number;

    use super::{
        core_map_number, demo_url_matches_filename, direct_import_skip, directory_rekey_check,
        forfeit, legacy_file_is_combine, match_info, select_match_source, split_candidates,
        stats_demos, stats_ids, stats_match_type, Args, CoreMatch, MatchSource,
    };

    fn args() -> Args {
        Args {
            command: None,
            directory: None,
            tier: None,
            season: None,
            match_day: None,
            fix_core_scores: None,
            fix_team_names: None,
            combine: false,
            league: false,
        }
    }

    fn league(demo_url: Option<&str>) -> CoreMatch {
        CoreMatch {
            id: 8088,
            match_type: "REGULATION".to_owned(),
            is_playoff: false,
            is_bo3: false,
            season: 20,
            tier: Some("Premier".to_owned()),
            match_day: Some("M10".to_owned()),
            match_date: None,
            demo_url: demo_url.map(str::to_owned),
        }
    }

    /// A merged FA Colo row whose legacy id 8088 collides with the regulation match.
    fn combine(demo_url: Option<&str>) -> CoreMatch {
        CoreMatch {
            id: 19773,
            match_type: "FA_COLO".to_owned(),
            is_playoff: false,
            is_bo3: false,
            season: 20,
            tier: Some("Premier".to_owned()),
            match_day: None,
            match_date: None,
            demo_url: demo_url.map(str::to_owned),
        }
    }

    #[test]
    fn archive_extensions_are_trimmed_symmetrically_and_names_compare_exactly() {
        assert!(demo_url_matches_filename(
            Some("https://cscdemos.nyc3.cdn.digitaloceanspaces.com/s20/M10/s20-M10-Demons-vs-Foo-mid8088-0_de_anubis.dem.zip"),
            "s20-M10-Demons-vs-Foo-mid8088-0_de_anubis.dem.7z"
        ));
        assert!(!demo_url_matches_filename(
            Some("https://example.invalid/s20/prefix-s20-mid8088-map1.7z"),
            "s20-mid8088-map1.dem"
        ));
    }

    #[test]
    fn persisted_urls_resolve_a_realistic_colliding_id() {
        // Core id 8005 exists in both tables with these production-shaped URLs.
        let league = league(Some(
            "https://f005.backblazeb2.com/file/csc-demo-archive/s19/M07/s19-M07-PhoFighters-vs-Nightshades-mid8005.7z",
        ));
        let combine = combine(Some(
            "https://cscdemos.nyc3.cdn.digitaloceanspaces.com/s20/Combines/05-03/combine-contender-mid8005-0_de_nuke-2026-05-04_05-56-55.dem.zip",
        ));
        let args = args();

        assert_eq!(
            select_match_source(
                8005,
                Some(&league),
                Some(&combine),
                "s19-M07-PhoFighters-vs-Nightshades-mid8005.dem",
                &args
            )
            .unwrap(),
            MatchSource::League
        );
        assert_eq!(
            select_match_source(
                8005,
                Some(&league),
                Some(&combine),
                "combine-contender-mid8005-0_de_nuke-2026-05-04_05-56-55.dem.7z",
                &args
            )
            .unwrap(),
            MatchSource::Combine
        );
    }

    #[test]
    fn collision_without_url_evidence_uses_filename_then_defaults_to_league() {
        let league = league(None);
        let combine = combine(None);
        let args = args();

        assert_eq!(
            select_match_source(
                8088,
                Some(&league),
                Some(&combine),
                "manual-combine-mid8088.dem",
                &args
            )
            .unwrap(),
            MatchSource::Combine
        );
        assert_eq!(
            select_match_source(
                8088,
                Some(&league),
                Some(&combine),
                "renamed-mid8088.dem",
                &args
            )
            .unwrap(),
            MatchSource::League
        );
    }

    #[test]
    fn combine_only_row_requires_positive_evidence_or_explicit_flag() {
        let combine = combine(None);
        let mut args = args();
        assert!(select_match_source(
            8088,
            None,
            Some(&combine),
            "historical-league-mid8088.dem",
            &args
        )
        .is_err());

        args.combine = true;
        assert_eq!(
            select_match_source(8088, None, Some(&combine), "renamed-mid8088.dem", &args).unwrap(),
            MatchSource::Combine
        );
    }

    #[test]
    fn no_mid_fallback_preserves_combine_typing_and_honors_overrides() {
        let mut args = args();
        assert!(legacy_file_is_combine(
            &args,
            "season20-combine-contender.dem"
        ));

        args.league = true;
        assert!(!legacy_file_is_combine(
            &args,
            "season20-combine-contender.dem"
        ));

        args.league = false;
        args.combine = true;
        assert!(legacy_file_is_combine(&args, "renamed-recording.dem"));
    }

    #[test]
    fn stats_match_type_maps_core_types() {
        assert_eq!(stats_match_type("REGULATION", false).unwrap(), "Regulation");
        assert_eq!(stats_match_type("REGULATION", true).unwrap(), "Playoff");
        assert_eq!(stats_match_type("COMBINE", false).unwrap(), "Combine");
        assert_eq!(stats_match_type("FA_COLO", false).unwrap(), "FAColo");
        assert!(stats_match_type("SCRIM", false).is_err());
        assert!(stats_match_type("PRESEASON", false).is_err());
    }

    #[test]
    fn two_candidates_split_and_disambiguate_by_filename() {
        let league = league(Some(
            "https://f005.backblazeb2.com/file/csc-demo-archive/s19/M07/s19-M07-PhoFighters-vs-Nightshades-mid8088.7z",
        ));
        let rows = [combine(None), league];
        let (league, combine) = split_candidates(8088, &rows).unwrap();
        let args = args();

        let pick =
            |filename| match select_match_source(8088, league, combine, filename, &args).unwrap() {
                MatchSource::League => league.unwrap(),
                MatchSource::Combine => combine.unwrap(),
            };
        let regulation =
            match_info(pick("s19-M07-PhoFighters-vs-Nightshades-mid8088.dem")).unwrap();
        assert_eq!(regulation.match_id, "8088");
        assert_eq!(regulation.match_type, "Regulation");
        assert_eq!(regulation.match_day, "M10");

        let fa_colo = match_info(pick("fa-colo-Premier-mid8088-0_de_nuke.dem")).unwrap();
        // A legacy `mid8088` file posts the row's own Core id, never the legacy id.
        assert_eq!(fa_colo.match_id, "19773");
        assert_eq!(fa_colo.tier, None);
        assert_eq!(fa_colo.match_type, "FAColo");
        assert_eq!(fa_colo.match_day, "");
    }

    #[test]
    fn two_rows_of_the_same_kind_are_rejected() {
        assert!(split_candidates(8088, &[combine(None), combine(None)]).is_err());
        assert!(split_candidates(8088, &[league(None), league(None)]).is_err());
    }

    #[test]
    fn post_merge_combine_id_needs_no_filename_evidence() {
        let mut combine = combine(None);
        combine.id = 20001;
        assert_eq!(
            select_match_source(20001, None, Some(&combine), "renamed-mid20001.dem", &args())
                .unwrap(),
            MatchSource::Combine
        );
        assert_eq!(match_info(&combine).unwrap().match_id, "20001");
    }

    #[test]
    fn combine_sends_no_tier_but_regulation_keeps_it() {
        let body = |info: super::MatchInfo| {
            serde_json::to_value(super::StatsRequestBody {
                path: String::new(),
                match_id: info.match_id,
                season: info.season,
                tier: info.tier,
                match_day: info.match_day,
                match_type: info.match_type,
                match_date: None,
                fix_core_scores: false,
                fix_team_names: false,
            })
            .unwrap()
        };
        // The Combine row still carries a tier (old Core data).
        let combine = body(match_info(&combine(None)).unwrap());
        assert!(combine.get("tier").is_none());
        assert_eq!(combine["matchId"], "19773");
        let regulation = body(match_info(&league(None)).unwrap());
        assert_eq!(regulation["tier"], "Premier");
    }

    #[test]
    fn scrim_rows_are_not_imported() {
        let mut scrim = league(None);
        scrim.match_type = "SCRIM".to_owned();
        assert!(match_info(&scrim).is_err());
    }

    fn guard(rows: &[forfeit::MapRow]) -> forfeit::MapGuard {
        forfeit::MapGuard::from_rows(rows)
    }

    #[test]
    fn directory_import_allows_adjusted_zero_thirteen_and_bo3_thirteen_zero() {
        let adjusted = guard(&[forfeit::test_rows::played(6034, 1, 0, 13)]);
        assert_eq!(direct_import_skip(&adjusted, 1), None);
        let bo3 = guard(&[
            forfeit::test_rows::played(9001, 1, 13, 0),
            forfeit::test_rows::played(9001, 2, 7, 13),
        ]);
        assert_eq!(direct_import_skip(&bo3, 1), None);
        assert_eq!(direct_import_skip(&bo3, 2), None);
    }

    #[test]
    fn directory_import_skips_only_the_forfeited_map() {
        let mut forfeited = forfeit::test_rows::played(9001, 1, 0, 13);
        forfeited.is_forfeit = true;
        let bo3 = guard(&[forfeited, forfeit::test_rows::played(9001, 2, 13, 5)]);
        assert!(direct_import_skip(&bo3, 1).is_some());
        assert_eq!(direct_import_skip(&bo3, 2), None);
        let legacy = guard(&[forfeit::test_rows::played(9003, 1, 0, 1)]);
        assert_eq!(
            direct_import_skip(&legacy, 1),
            Some(forfeit::SkipReason::LegacyOneZero)
        );
    }

    #[test]
    fn directory_import_maps_filename_index_to_core_map_number() {
        assert_eq!(
            core_map_number("s20-M01-A-vs-B-mid9001-0_de_x.dem", true).unwrap(),
            1
        );
        assert_eq!(
            core_map_number("s20-M01-A-vs-B-mid9001-1_de_x.dem", true).unwrap(),
            2
        );
        assert_eq!(
            core_map_number("s20-M01-A-vs-B-mid9001-0_de_x.dem", false).unwrap(),
            1
        );
        assert!(core_map_number("s20-M01-A-vs-B-mid9001.dem", true).is_err());

        // BO3 with map 2 forfeited: the `-1_` file is skipped, the `-0_` file isn't.
        let mut forfeited = forfeit::test_rows::played(9001, 2, 0, 13);
        forfeited.is_forfeit = true;
        let bo3 = guard(&[forfeit::test_rows::played(9001, 1, 13, 6), forfeited]);
        let skip = |name: &str| direct_import_skip(&bo3, core_map_number(name, true).unwrap());
        assert_eq!(skip("s20-M01-A-vs-B-mid9001-0_de_x.dem"), None);
        assert!(skip("s20-M01-A-vs-B-mid9001-1_de_x.dem").is_some());
    }

    #[test]
    fn directory_import_does_not_skip_a_reversed_forfeit() {
        // Reversed by the tool: newest audit row is not a forfeit.
        let mut by_tool = forfeit::test_rows::played(9001, 1, 0, 0);
        by_tool.has_audit = true;
        assert_eq!(direct_import_skip(&guard(&[by_tool]), 1), None);
        // Cleared by hand and replayed: audited, so the flag decides, whatever
        // the score (a replay may finish 13-0 or 0-1 again).
        for (home, away) in [(7, 13), (13, 0), (0, 1)] {
            let mut by_hand = forfeit::test_rows::played(9001, 1, home, away);
            by_hand.has_audit = true;
            assert_eq!(direct_import_skip(&guard(&[by_hand]), 1), None);
        }
    }

    fn named(map: i32, name: &str, forfeited: bool) -> forfeit::MapRow {
        forfeit::MapRow {
            map_name: Some(name.to_owned()),
            is_forfeit: forfeited,
            ..forfeit::test_rows::played(9001, map, 13, 5)
        }
    }

    fn recorded(map: &str, file: &str) -> stats_demos::StatsDemo {
        stats_demos::StatsDemo {
            map: Some(map.to_owned()),
            demo_path: Some(format!("/demos/{file}.dem")),
            s3_key: Some(format!("s20/M1/{file}.dem.zip")),
        }
    }

    // BO3 whose map 1 (anubis) was forfeited and whose played map 2 (nuke)
    // was recorded with the same `-0_` digit as everything else (#242).
    fn forfeited_map_one() -> forfeit::MapGuard {
        guard(&[
            named(1, "de_anubis", true),
            named(2, "de_nuke", false),
            named(3, "de_inferno", false),
        ])
    }

    #[test]
    fn duplicate_zero_digit_filenames_resolve_through_stats_demos() {
        let entries = [
            stats_demos::StatsDemo {
                map: None,
                demo_path: None,
                s3_key: None,
            },
            recorded("de_nuke", "s20-M01-A-vs-B-mid9001-0_de_nuke-ts1"),
            recorded("de_inferno", "s20-M01-A-vs-B-mid9001-0_de_inferno-ts2"),
        ];
        let guard = forfeited_map_one();
        let resolve = |name: &str| resolve_core_map_number(name, Some(1), &entries, &guard);
        // The digit says map 1 (forfeited); stats_demos says maps 2 and 3.
        assert_eq!(
            resolve("s20-M01-A-vs-B-mid9001-0_de_nuke-ts1.dem").unwrap(),
            2
        );
        assert_eq!(
            resolve("s20-M01-A-vs-B-mid9001-0_de_inferno-ts2.dem.zip").unwrap(),
            3
        );
        assert_eq!(direct_import_skip(&guard, 2), None);
    }

    #[test]
    fn duplicate_zero_digit_filenames_resolve_through_core_map_names() {
        let guard = forfeited_map_one();
        let resolved =
            resolve_core_map_number("s20-M01-A-vs-B-mid9001-0_de_nuke.dem", Some(1), &[], &guard);
        assert_eq!(resolved.unwrap(), 2);
        let resolved = resolve_core_map_number(
            "s20-M01-A-vs-B-mid9001-0_de_anubis.dem",
            Some(1),
            &[],
            &guard,
        );
        assert_eq!(resolved.unwrap(), 1);
        assert!(direct_import_skip(&guard, 1).is_some());
    }

    #[test]
    fn ambiguous_filenames_are_rejected_when_a_map_is_forfeited() {
        let guard = forfeited_map_one();
        // No map name and no stats_demos entry: the digit alone can't be trusted.
        assert!(
            resolve_core_map_number("s20-M01-A-vs-B-mid9001-0_x.dem", Some(1), &[], &guard)
                .is_err()
        );
        // Two recordings of the same file name.
        let twins = [recorded("de_nuke", "dup"), recorded("de_nuke", "dup")];
        assert!(resolve_core_map_number("dup.dem", Some(1), &twins, &guard).is_err());
        // Same map played twice and no recording match.
        let repeated = guard_with_repeated_map();
        assert!(
            resolve_core_map_number("s20-mid9001-0_de_nuke.dem", Some(1), &[], &repeated).is_err()
        );
    }

    #[test]
    fn a_unique_core_map_name_beats_a_path_ordered_stats_demos_position() {
        // Core listed recordings in path order: map 2's file sits at index 0.
        let entries = [recorded("de_nuke", "s20-M01-A-vs-B-mid9001-0_de_nuke-ts1")];
        for forfeited in [true, false] {
            let guard = guard(&[named(1, "de_mirage", forfeited), named(2, "de_nuke", false)]);
            let resolved = resolve_core_map_number(
                "s20-M01-A-vs-B-mid9001-0_de_nuke-ts1.dem",
                Some(1),
                &entries,
                &guard,
            );
            assert_eq!(resolved.unwrap(), 2);
        }
    }

    #[test]
    fn a_repeated_map_name_never_trusts_a_stats_demos_position_beside_a_forfeit() {
        // Maps 1 and 2 are both Nuke, map 1 forfeited; Core's path-order list
        // puts the playable map 2 recording first, where it reads as map 1.
        let entries = [recorded("de_nuke", "s20-mid9001-0_de_nuke-ts2")];
        let forfeited = guard(&[named(1, "de_nuke", true), named(2, "de_nuke", false)]);
        let resolved = resolve_core_map_number(
            "s20-mid9001-0_de_nuke-ts2.dem",
            Some(1),
            &entries,
            &forfeited,
        );
        assert!(resolved.is_err(), "{resolved:?}");
        // Without a skipped map the position may break the tie, but only
        // between the maps the filename names.
        let played = guard(&[
            named(1, "de_inferno", false),
            named(2, "de_nuke", false),
            named(3, "de_nuke", false),
        ]);
        let resolved =
            resolve_core_map_number("s20-mid9001-0_de_nuke-ts2.dem", Some(1), &entries, &played);
        assert!(resolved.is_err(), "{resolved:?}");
        let entries = [
            recorded("de_inferno", "s20-mid9001-0_de_inferno-ts1"),
            recorded("de_nuke", "s20-mid9001-0_de_nuke-ts2"),
        ];
        let resolved =
            resolve_core_map_number("s20-mid9001-0_de_nuke-ts2.dem", Some(1), &entries, &played);
        assert_eq!(resolved.unwrap(), 2);
    }

    #[test]
    fn an_unnamed_stats_demos_file_is_trusted_only_without_skipped_maps() {
        let entries = [
            recorded("de_mirage", "a-de_mirage"),
            stats_demos::StatsDemo {
                map: None,
                demo_path: Some("/demos/auto0-unnamed.dem".to_owned()),
                s3_key: None,
            },
        ];
        let played = guard(&[named(1, "de_mirage", false), named(2, "de_nuke", false)]);
        assert_eq!(
            resolve_core_map_number("auto0-unnamed.dem", Some(1), &entries, &played).unwrap(),
            2
        );
        let forfeited = guard(&[named(1, "de_mirage", true), named(2, "de_nuke", false)]);
        assert!(
            resolve_core_map_number("auto0-unnamed.dem", Some(1), &entries, &forfeited).is_err()
        );
    }

    fn guard_with_repeated_map() -> forfeit::MapGuard {
        guard(&[
            named(1, "de_anubis", true),
            named(2, "de_nuke", false),
            named(3, "de_nuke", false),
        ])
    }

    #[test]
    fn unresolved_filenames_keep_the_digit_when_nothing_is_forfeited() {
        let guard = guard(&[named(1, "de_anubis", false), named(2, "de_nuke", false)]);
        assert_eq!(
            resolve_core_map_number("s20-mid9001-1_unknown.dem", Some(2), &[], &guard).unwrap(),
            2
        );
    }

    #[test]
    fn directory_import_skips_reviewed_void_maps() {
        let void = guard(&[forfeit::test_rows::played(7339, 1, 0, 0)]);
        assert_eq!(
            direct_import_skip(&void, 1),
            Some(forfeit::SkipReason::ReviewedVoid)
        );
    }

    #[test]
    fn directory_import_blocks_a_legacy_positional_id_beside_its_canonical_target() {
        // Maps 1, 3 were stored positionally as `_0`, `_1`; map 3 now writes `_2`.
        let gap = guard(&[named(1, "de_dust2", false), named(3, "de_mirage", false)]);
        let row = |id: &str, map: &str| stats_ids::StatsMatch {
            match_id: id.to_owned(),
            map_name: map.to_owned(),
        };
        let legacy = [row("9001_0", "de_dust2"), row("9001_1", "de_mirage")];
        let error = directory_rekey_check(9001, &legacy, &gap, 3).unwrap_err();
        assert!(
            error.to_string().starts_with("legacy_rekey_required")
                && error.to_string().contains("9001_1"),
            "{error}"
        );
        let canonical = [row("9001_0", "de_dust2"), row("9001_2", "de_mirage")];
        directory_rekey_check(9001, &canonical, &gap, 3).unwrap();
        directory_rekey_check(9001, &[], &gap, 3).unwrap();
        // Without Core's map_name, nothing proves `_2` already holds map 3.
        let unnamed = guard(&[
            forfeit::test_rows::played(9001, 1, 13, 5),
            forfeit::test_rows::played(9001, 3, 13, 7),
        ]);
        let error = directory_rekey_check(9001, &canonical, &unnamed, 3).unwrap_err();
        assert!(error.to_string().contains("9001_2"), "{error}");
        directory_rekey_check(9001, &canonical[..1], &unnamed, 3).unwrap();
    }

    #[test]
    fn core_map_number_parses_multi_digit_suffix_and_checks_overflow() {
        assert_eq!(
            core_map_number("s20-mid9001-0_de_nuke.dem", true).unwrap(),
            1
        );
        assert_eq!(
            core_map_number("s20-mid9001-10_unknown.dem", true).unwrap(),
            11
        );
        assert!(core_map_number("s20-mid9001-99999999999_unknown.dem", true).is_err());
    }

    #[test]
    fn directory_rejects_unplayed_sweep_placeholder_map() {
        let placeholder = forfeit::MapRow {
            has_winner: false,
            ..forfeit::test_rows::played(9001, 3, 0, 0)
        };
        let sweep = guard(&[
            named(1, "de_nuke", false),
            named(2, "de_mirage", false),
            placeholder,
        ]);
        let fallback = core_map_number("s20-mid9001-2_unknown.dem", true).unwrap();
        assert!(
            resolve_core_map_number("s20-mid9001-2_unknown.dem", Some(fallback), &[], &sweep)
                .is_err()
        );
    }
}
