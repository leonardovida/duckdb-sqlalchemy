# DuckDB SQLAlchemy documentation

[Open the site](https://leonardovida.github.io/duckdb-sqlalchemy/) or browse the
source guides below.

| Task | Guides |
| --- | --- |
| Pick a driver and install it | [Compare drivers](overview.md) · [Get started](getting-started.md) · [Migrate from duckdb-engine](migration-from-duckdb-engine.md) |
| Connect an application | [URLs and Quack](connection-urls.md) · [Apache Superset](superset.md) · [Configuration](configuration.md) · [MotherDuck](motherduck.md) · [Dives](dives.md) |
| Query data | [ORM](orm.md) · [Parquet](parquet.md) · [Table functions and COPY](olap.md) · [pandas and Jupyter](pandas-jupyter.md) |
| Manage a schema | [Alembic](alembic.md) · [Types and SQL behavior](types-and-caveats.md) |
| Diagnose problems | [Troubleshooting](troubleshooting.md) · [Performance](performance.md) · [Compatibility](adoption.md) · [Behavior changes](breaking-changes.md) |

See the [example scripts](../examples/README.md) for complete workflows.

## Preview a documentation change

From the repository root, use Ruby with Jekyll 3.10, `jekyll-seo-tag` and
`jekyll-sitemap` installed, plus Python 3.10 or newer. This builds the site
with the same project prefix used on GitHub Pages.

```sh
JEKYLL_ENV=production jekyll build --source docs --destination site/duckdb-sqlalchemy
python3 scripts/build_docs.py site/duckdb-sqlalchemy
python3 -m http.server 8000 --bind 127.0.0.1 --directory site
```

Open [the local homepage](http://127.0.0.1:8000/duckdb-sqlalchemy/).
Repeat both build steps after editing Markdown. The second step checks
internal links, anchors, descriptions and sitemap coverage. It also generates
`search.json` from the rendered sections, copies [the agent index](../llms.txt)
and builds `llms-full.txt` from the current guides. The historical archive
remains available as a separate link.

## Add a guide

1. Create a Markdown file with `layout: default`, a unique title and a specific
   description in the YAML front matter. Use one H1 and descriptive H2 sections.
2. Add the page to [navigation](./_data/navigation.yml), this list and
   [the agent index](../llms.txt). Use the published `.html` paths in guide
   links. Preserve section anchors when revising a published page.
3. Run code samples against disposable local data and include expected results.
   Label examples that need credentials, write remote data or incur charges.
4. Preview the page, check the search results and review the mobile layout.
   Pull requests build and check the site. Merging a documentation change to
   `main` deploys it through [GitHub Pages](../.github/workflows/pages.yml).

The site uses a locally hosted DM Sans Latin variable font from
[Fontsource](https://fontsource.org/fonts/dm-sans) under the
[SIL Open Font License](assets/dm-sans-LICENSE.txt).
