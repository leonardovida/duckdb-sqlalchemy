// The page, its code and all guide links are readable without JavaScript.
const article = document.querySelector("article");
const toc = document.querySelector(".toc");
if (toc) {
  const headings = [...article.querySelectorAll("h2[id]")];
  const links = headings.map(heading => {
    const link = document.createElement("a");
    link.href = "#" + heading.id;
    link.textContent = heading.textContent;
    toc.append(link);
    return link;
  });
  toc.hidden = !headings.length;
  function showSection() {
    const active = headings.findLastIndex(heading => heading.getBoundingClientRect().top <= 130);
    links.forEach((link, i) => {
      if (i === active) link.setAttribute("aria-current", "location");
      else link.removeAttribute("aria-current");
    });
  }
  if (navigator.clipboard) {
    const button = document.createElement("button");
    button.className = "copy-page";
    button.textContent = "Copy page as Markdown";
    button.setAttribute("aria-live", "polite");
    button.addEventListener("click", async () => {
      const label = button.textContent;
      button.disabled = true;
      try {
        const source = document.querySelector('link[type="text/markdown"]').href;
        const response = await fetch(source);
        if (!response.ok) throw new Error();
        await navigator.clipboard.writeText(await response.text());
        button.textContent = "Copied";
      } catch {
        button.textContent = "Copy failed";
      }
      setTimeout(() => { button.textContent = label; button.disabled = false; }, 1800);
    });
    toc.append(button);
  }
  showSection();
  window.addEventListener("scroll", showSection, { passive: true });
}

if (navigator.clipboard) {
  for (const pre of article.querySelectorAll("pre")) {
    const wrapper = document.createElement("div");
    wrapper.className = "sample";
    const button = document.createElement("button");
    button.className = "copy";
    button.setAttribute("aria-label", "Copy code");
    button.setAttribute("aria-live", "polite");
    button.title = "Copy code";
    const icon = '<svg width="17" height="17" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.6" aria-hidden="true"><rect x="7" y="7" width="11" height="11" rx="2"/><path d="M4 13H3a1 1 0 0 1-1-1V3a1 1 0 0 1 1-1h9a1 1 0 0 1 1 1v1"/></svg>';
    button.innerHTML = icon;
    pre.before(wrapper);
    wrapper.append(pre, button);
    let timer;
    button.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(pre.textContent.trimEnd());
        button.textContent = "Copied";
      } catch {
        window.getSelection().selectAllChildren(pre);
        button.textContent = "Selected";
      }
      clearTimeout(timer);
      timer = setTimeout(() => { button.innerHTML = icon; }, 1800);
    });
  }
}

const dialog = document.querySelector("#search");
const openSearch = document.querySelector("#open-search");
const input = dialog.querySelector("input");
const results = dialog.querySelector("nav");
const statusLine = dialog.querySelector("[role=status]");
let sections;

function renderMatches() {
  results.replaceChildren();
  if (!sections) return;
  const terms = input.value.toLowerCase().trim().split(/\s+/).filter(Boolean);
  if (!terms.length) {
    statusLine.textContent = "Try read_parquet, pool or primary key.";
    return;
  }
  const matches = [];
  for (const section of sections) {
    const title = section.title.toLowerCase();
    const page = section.page.toLowerCase();
    let score = 0;
    for (const term of terms) {
      if (title.includes(term)) score += 10;
      else if (section.text.includes(term)) score += 3;
      else if (page.includes(term)) score += 1;
      else { score = 0; break; }
    }
    if (!score) continue;
    // Prefer current guides to historical mentions unless searching for a version.
    if (section.url.startsWith("breaking-changes.html") && !terms.some(t => title.includes(t))) {
      score *= 0.25;
    }
    if (title === page) score += 1;
    matches.push({ section, score });
  }
  matches.sort((a, b) => b.score - a.score);
  statusLine.textContent = matches.length ? "Matching sections" : "No results. Try a shorter search.";
  for (const { section } of matches.slice(0, 12)) {
    const link = document.createElement("a");
    link.href = section.url;
    link.textContent = section.title;
    if (section.page !== section.title) {
      const guide = document.createElement("small");
      guide.textContent = section.page;
      link.append(guide);
    }
    link.addEventListener("click", () => dialog.close());
    results.append(link);
  }
}

async function startSearch() {
  dialog.showModal();
  input.focus();
  input.select();
  if (sections) return;
  statusLine.textContent = "Loading guides…";
  try {
    const response = await fetch("search.json");
    if (!response.ok) throw new Error();
    sections = await response.json();
    renderMatches();
  } catch {
    statusLine.textContent = "Search is unavailable. Use the Guides link to browse the index.";
  }
}

if (dialog.showModal) {
  openSearch.hidden = false;
  openSearch.addEventListener("click", startSearch);
  input.addEventListener("input", renderMatches);
  document.addEventListener("keydown", event => {
    if (!dialog.open && event.key === "/" && !event.metaKey && !event.ctrlKey && !event.altKey) {
      event.preventDefault();
      startSearch();
    }
  });
  dialog.addEventListener("keydown", event => {
    const items = [input, ...results.querySelectorAll("a")];
    const index = items.indexOf(document.activeElement);
    if (event.key === "Enter" && index === 0) {
      event.preventDefault();
      items[1]?.click();
    } else if (index >= 0 && ["ArrowUp", "ArrowDown"].includes(event.key)) {
      event.preventDefault();
      const direction = event.key === "ArrowUp" ? -1 : 1;
      items[(index + direction + items.length) % items.length].focus();
    }
  });
}
