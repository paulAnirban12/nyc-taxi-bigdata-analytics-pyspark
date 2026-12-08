# How to upload this project to GitHub

Do **not** upload the official Parquet taxi files or large outputs. `.gitignore` excludes `data/raw`, `data/sample`, `outputs` except `.gitkeep`. GitHub can hold source code, notebooks, unit tests and documentation. Publish selected plots separately later if your team agrees. After a verified real-data run, use `python scripts\publish_results.py --confirm-real` to copy small reports/charts into tracked `docs/results/`.

## Beginner method: GitHub website

1. Sign into GitHub → click **New repository**.
2. Name it `nyc-taxi-spark-bigdata` and choose Public or Private.
3. After extracting the ZIP, use GitHub's **Add file → Upload files** (or GitHub Desktop) to add repository source files. The browser upload UI may be cumbersome for whole folders; GitHub Desktop or Git below is safer.
4. Make sure `data/raw/*.parquet` is not uploaded.
5. Add your generated screenshots or selected results after the code works, and explain where each number came from.

## Recommended method: Git command line / GitHub Desktop

From the project root:

```cmd
cd /d C:\spark_v_project
git init
git add .
git status
git commit -m "Build Spark NYC Taxi Big Data V analytics project"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/nyc-taxi-spark-bigdata.git
git push -u origin main
```

Create the empty repository on GitHub first. Replace `YOUR_USERNAME` and repository name; do NOT paste your password or access token into shared files. If the remote repository already has commits (e.g. an auto-generated README), use a GitHub Desktop clone or reconcile histories rather than blindly forcing a push.

## Recommended repository presentation

- README: project question, setup, real results and screenshots.
- Requirements: package versions.
- `docs/`: V matrix, method and report template.
- `tests/`: simple reproducible checks.
- `notebooks/`: commented learning walkthrough.
- `screenshots/` (optional): real master/worker dashboard and measured charts.

### Suggested final commit sequence

1. `Initial Spark pipeline and local sample fixture`
2. `Add official data analysis outputs and validation evidence` (selected small files only)
3. `Add cluster dashboard screenshot and report`
4. `Finalize project presentation and documentation`
