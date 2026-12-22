"""
Automated Git Synchronization Engine for Multi-Index Option Trading Bot.
Automatically commits and pushes active position updates and journal logs to GitHub.
"""
import os
import subprocess
import time

LIVE_STATE_FILES = [
    "data/growth.json", "data/hybrid_position.json", "data/hybrid_spot.csv",
    "data/nifty_fut_1min_real.csv",
    "data/trade_journal.csv",
    "data/final_e.json",
    "data/trade_journal.md",
    "data/futures_journal.csv",
    "data/futures_state.json",
    "data/active_positions.json",
    "data/sent_alerts.json",
    "data/audited_days.json",
]


def _non_interactive_git_env() -> dict:
    git_env = os.environ.copy()
    git_env["GIT_TERMINAL_PROMPT"] = "0"
    git_env["GCM_INTERACTIVE"] = "never"
    git_env["GIT_ASKPASS"] = "echo"
    return git_env


def unified_destination():
    """Only the ANT main workflow can publish the unified paper journals."""
    return (os.getenv("GITHUB_ACTIONS")=="true"
            and os.getenv("GITHUB_REF")=="refs/heads/main"
            and os.getenv("GITHUB_REPOSITORY")=="don9116969-cmd/NF-OP-ANT"
            and os.getenv("GITHUB_REPOSITORY_ID")=="1489787536")


def git_sync_push(commit_msg: str, max_retries: int = 2) -> bool:
    if os.getenv("NFOP_NINE")=="1":
        from src.nine import PUBLISH
        if not unified_destination():
            return False
        with PUBLISH:
            try:
                paths=[f for f in LIVE_STATE_FILES+["data/nifty_1min_real.csv","data/banknifty_1min_real.csv"] if os.path.isfile(f)]
                def run(*args):
                    return subprocess.run(["git",*args],capture_output=True,timeout=20,check=True)
                run("add","--",*paths)
                if run("diff","--cached","--name-only","--",*paths).stdout:
                    run("commit","-m",commit_msg+" [skip ci]","--",*paths)
                run("push","origin","HEAD:refs/heads/main")
                return True
            except (OSError,subprocess.SubprocessError):
                return False
    return _push(commit_msg,max_retries)


def _push(commit_msg,max_retries):
    """
    Stages and pushes journal, active positions, and ledger to GitHub remote origin.
    Non-blocking: Uses non-interactive git environment and strict timeouts to ensure
    it never halts trading bot execution. On local runs without push access, rolls back
    the unpushed local commit so local main never diverges from cloud/main.
    """
    try:
        # Check if inside git repository
        repo_check = subprocess.run(["git", "rev-parse", "--is-inside-work-tree"], capture_output=True, text=True, timeout=5)
        if repo_check.returncode != 0:
            return False

        # Set user if not already set (e.g. inside GitHub Actions runner)
        subprocess.run(["git", "config", "user.name", "Nifty Bot Cloud Runner"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        subprocess.run(["git", "config", "user.email", "bot@github-actions.internal"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)

        # Stage journal, candle datasets, and execution state tracking files
        files_to_add = LIVE_STATE_FILES + [
            "data/nifty_1min_real.csv",
            "data/banknifty_1min_real.csv",
            "data/nifty_fut_1min_real.csv",
        ]
        existing_files = [f for f in files_to_add if os.path.exists(f)]
        if not existing_files:
            return False

        subprocess.run(["git", "add"] + existing_files, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)

        # Check if there are changes staged
        diff_res = subprocess.run(["git", "diff", "--staged", "--quiet"], check=False, timeout=5)
        if diff_res.returncode == 0:
            # No changes to commit
            return True

        # Commit changes locally
        commit_res = subprocess.run(
            ["git", "commit", "-m", f"{commit_msg} [skip ci]"],
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
        created_local_commit = (commit_res.returncode == 0)

        # Determine environment and timeouts
        is_ci = bool(os.getenv("GITHUB_ACTIONS"))
        retries = max_retries if is_ci else 1
        timeout_sec = 20 if is_ci else 12
        git_env = _non_interactive_git_env()

        # Check for GitHub Actions environment with GITHUB_TOKEN or local remote
        remote_target = "origin"
        token = os.getenv("GITHUB_TOKEN")
        repo = os.getenv("GITHUB_REPOSITORY")
        if token and repo:
            remote_target = f"https://x-access-token:{token}@github.com/{repo}.git"
        else:
            res = subprocess.run(["git", "remote"], capture_output=True, text=True, timeout=5)
            remotes = res.stdout.split()
            if "cloud" in remotes:
                remote_target = "cloud"
            elif "origin" in remotes:
                remote_target = "origin"

        # Push with pull --rebase retry loop (aborting any conflicted rebase cleanly)
        for attempt in range(retries):
            try:
                rebase_res = subprocess.run(
                    ["git", "pull", "--rebase", "--autostash", remote_target, "main"],
                    check=False,
                    capture_output=True,
                    text=True,
                    env=git_env,
                    timeout=timeout_sec
                )
                if rebase_res.returncode != 0:
                    subprocess.run(
                        ["git", "rebase", "--abort"],
                        check=False,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        env=git_env,
                        timeout=10,
                    )
                    print("[GIT-SYNC] Rebase conflict during pull; aborted rebase cleanly.")
                    break
                push_cmd = ["git"]
                if not is_ci:
                    push_cmd += ["-c", "credential.helper="]
                push_cmd += ["push", remote_target, "main"]
                push_res = subprocess.run(
                    push_cmd,
                    capture_output=True,
                    text=True,
                    check=False,
                    env=git_env,
                    timeout=timeout_sec
                )
                if push_res.returncode == 0:
                    print(f"[GIT-SYNC] Successfully pushed to GitHub: '{commit_msg}'")
                    return True
            except subprocess.TimeoutExpired:
                pass
            time.sleep(1)

        if not is_ci and created_local_commit:
            subprocess.run(
                ["git", "reset", "--mixed", "HEAD~1"],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
            print("[GIT-SYNC] Remote push unavailable locally; keeping main fast-forwardable without unpushed audit commits.")
        else:
            print("[GIT-SYNC] Local commit recorded. Remote push deferred.")
        return False
    except Exception as e:
        print(f"[GIT-SYNC] Auto-sync notice: {e}")
        return False


def git_sync_pull() -> bool:
    """
    Synchronizes local state with the remote GitHub repository (preferring cloud/main).
    When local main is clean (ahead == 0), fast-forwards main cleanly after clearing any
    stale uncommitted edits inside data/. If local main has unpushed commits (ahead > 0),
    still refreshes authoritative live journal/state files from the remote branch so
    local result checks always match live Actions + Telegram truth.
    """
    try:
        git_env = _non_interactive_git_env()
        res_rem = subprocess.run(["git", "remote"], capture_output=True, text=True, timeout=5)
        available_remotes = res_rem.stdout.split()
        remotes_to_try = [r for r in ["cloud", "origin"] if r in available_remotes]

        for remote in remotes_to_try:
            fetch_res = subprocess.run(
                ["git", "fetch", remote, "main"],
                capture_output=True,
                text=True,
                check=False,
                env=git_env,
                timeout=45,
            )
            if fetch_res.returncode != 0:
                continue

            remote_ref = f"{remote}/main"
            counts = subprocess.run(
                ["git", "rev-list", "--left-right", "--count", f"HEAD...{remote_ref}"],
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
            if counts.returncode != 0 or len(counts.stdout.strip().split()) != 2:
                continue

            ahead, behind = map(int, counts.stdout.strip().split())
            if ahead == 0 and behind == 0:
                print(f"[GIT-SYNC] Synchronized with remote GitHub repository ({remote_ref}).")
                return True

            if ahead == 0 and behind > 0:
                subprocess.run(
                    ["git", "checkout", "--", "data/"],
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                )
                merge_res = subprocess.run(
                    ["git", "merge", "--ff-only", remote_ref],
                    capture_output=True,
                    text=True,
                    check=False,
                    env=git_env,
                    timeout=30,
                )
                if merge_res.returncode == 0:
                    print(f"[GIT-SYNC] Synchronized with remote GitHub repository ({remote_ref}).")
                    return True

            if ahead > 0:
                print(
                    f"[GIT-SYNC] Notice: Local branch is ahead of {remote_ref} by {ahead} commit(s) "
                    f"(behind by {behind}). Syncing authoritative live journal files from {remote_ref}..."
                )
                if behind > 0:
                    ls_res = subprocess.run(
                        ["git", "ls-tree", "-r", "--name-only", remote_ref, "--", "data/"],
                        capture_output=True,
                        text=True,
                        check=False,
                        timeout=10,
                    )
                    remote_data_files = set(ls_res.stdout.splitlines()) if ls_res.returncode == 0 else set()
                    files_to_pull = [f for f in LIVE_STATE_FILES if f in remote_data_files or os.path.exists(f)]
                    if files_to_pull:
                        subprocess.run(
                            ["git", "checkout", remote_ref, "--"] + files_to_pull,
                            check=False,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            timeout=15,
                        )
                return True
    except Exception as e:
        print(f"[GIT-SYNC] Pull notice: {e}")
    return False
