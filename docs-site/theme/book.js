// The docs pages' script, in place of mdBook's: "On this page", copy buttons, the marks
// in a terminal block, and the page list on a small screen. A page reads the same without it.
const said = document.getElementById("said");

// searcher.js asks this before it takes "/" or "s" for itself.
// eslint-disable-next-line no-unused-vars
function mdbook_something_else_has_focus(e) {
  return /^(?:input|select|textarea)$/i.test(e.target.nodeName);
}

// mdBook leaves an empty link in a heading that holds a link of its own.
for (const a of document.querySelectorAll("main a.header:empty")) a.remove();

// The page's sections: beside the text on a wide screen, folded under the opening on others.
const toc = document.getElementById("toc");
const heads = [...document.querySelectorAll("main h2[id]")];
if (toc && heads.length > 1) {
  const list = document.createElement("ol");
  const links = heads.map((h) => {
    const a = document.createElement("a");
    a.href = "#" + h.id;
    a.innerHTML = h.querySelector("a.header")?.innerHTML ?? h.innerHTML;
    const li = document.createElement("li");
    li.append(a);
    list.append(li);
    return a;
  });
  toc.append(list);
  toc.hidden = false;
  const wide = matchMedia("(min-width:1280px)");
  const opening = document.querySelector("main h1 + p") ?? document.querySelector("main h1");
  const place = () => {
    toc.open = wide.matches;
    if (wide.matches) document.querySelector(".shell").append(toc);
    else opening?.after(toc);
  };
  place();
  wide.addEventListener("change", place);
  let last = null;
  const follow = () => {
    const now = links[heads.findLastIndex((h) => h.getBoundingClientRect().top < 120)] ?? null;
    if (now === last) return;
    last?.removeAttribute("aria-current");
    now?.setAttribute("aria-current", "location");
    if (now && wide.matches) {
      const row = now.getBoundingClientRect(), box = toc.getBoundingClientRect();
      if (row.bottom > box.bottom || row.top < box.top) toc.scrollTop += row.top - box.top - box.height / 2;
    }
    last = now;
  };
  follow();
  addEventListener("scroll", follow, { passive: true });
}

// A terminal block: the prompt and comments dimmed, a typed command bold, the lines an
// action changed coloured. In a test file (FILES) a line's first word is bold and quoted
// text coloured. Each line is a box of its own, so that one too long for the block goes
// on under its text.
const FILES = /language-(?:bt|gherkin)/;
const SHELL = /language-(?:sh|bash|console|powershell)/;
// Text and JSON wrap the same way. In Python or YAML a wrapped line would read as another one: those scroll.
const WRAPS = /language-(?:text|json|bt|gherkin)/;
// Where a long line may break: a long address at its slashes, JSON after a comma, and never inside an option.
const BREAKS = /(?<=:\/\/\S*[^\s/])(?=\/[^\s/])|(?<=[\]}"\w],)(?=["{[])/;
const OPTION = /((?<![\w-])--?[A-Za-z][\w-]{0,30}(?![\w-]))/;
const QUOTED = /("(?:[^"\\]|\\.)*"|'[^']*'|\$\{[^}]*\})/;
function mark(code) {
  const file = FILES.test(code.className);
  const rows = document.createDocumentFragment();
  let out;
  const add = (tag, text) => {
    if (!text) return;
    const to = tag ? out.appendChild(document.createElement(tag)) : out;
    text.split(BREAKS).forEach((part, i) => {
      if (i) to.append(document.createElement("wbr"));
      part.split(OPTION).forEach((piece, j) => {
        if (j % 2 && piece.includes("-", 1)) {
          const whole = to.appendChild(document.createElement("span"));
          whole.className = "nb";
          whole.textContent = piece;
        } else if (piece) {
          to.append(piece);
        }
      });
    });
  };
  for (const line of code.textContent.replace(/\n$/, "").split("\n")) {
    out = rows.appendChild(document.createElement("span"));
    out.className = "ln";
    const indent = line.search(/\S/);
    if (indent > 0) out.style.setProperty("--in", Math.min(indent, 8) + 2);
    const comment = line.match(/(?:^|\s{1,})#(?:\s|!).*$/);
    const quoted = comment && (line.slice(0, comment.index).split(/["']/).length - 1) % 2;
    const end = comment && !quoted ? comment.index : line.length;
    if (line.startsWith("$ ")) {
      add("i", "$ ");
      add("b", line.slice(2, end));
    } else if (file) {
      const word = line.slice(0, end).match(/^\s*(?:[\w-]+:?|\*)/)?.[0] ?? "";
      add("b", word);
      line.slice(word.length, end).split(QUOTED).forEach((part, i) => add(i % 2 ? "em" : "", part));
    } else {
      add(/^[+~] /.test(line) ? "em" : "", line.slice(0, end));
    }
    add("i", line.slice(end));
  }
  code.replaceChildren(rows);
}

// What Copy takes: of a block that shows commands and their answers, the commands alone.
const HEREDOC = /<<-?\s*['"]?(\w+)['"]?/;
function commands(text) {
  if (!/^\$ /m.test(text)) return text.trim();
  const out = [];
  let end = null, more = false;
  for (const line of text.split("\n")) {
    if (line.startsWith("$ ") || end || more) {
      const said = line.startsWith("$ ") && !end && !more ? line.slice(2) : line;
      out.push(said);
      if (end) { if (line.trim() === end) end = null; }
      else end = said.match(HEREDOC)?.[1] ?? null;
      more = !end && said.endsWith("\\");
    }
  }
  return out.join("\n");
}

// A block whose first line is only a file's name in a comment is that file: its name goes over it.
const NAME = /^(?:#|\/\/) ((?:[\w@.=-]+\/)*[\w@.-]+\.\w+)\n+/;

for (const pre of document.querySelectorAll("main pre")) {
  const code = pre.querySelector("code");
  if (!code) continue;
  const name = SHELL.test(code.className) ? null : code.textContent.match(NAME);
  if (name) code.textContent = code.textContent.slice(name[0].length);
  const text = commands(code.textContent);
  const shell = SHELL.test(code.className), wraps = shell || WRAPS.test(code.className);
  if (wraps) mark(code);
  const box = document.createElement("div");
  box.className = wraps ? "copy" : "copy wide";
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = "Copy";
  button.setAttribute("aria-label", shell ? "Copy the commands" : "Copy this block");
  button.addEventListener("click", async () => {
    let label = "Copied";
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      getSelection().selectAllChildren(code);
      label = "Selected";
    }
    button.textContent = label;
    said.textContent = label === "Copied" ? "Copied to the clipboard" : "Text selected: copy it with your keyboard";
    setTimeout(() => { button.textContent = "Copy"; said.textContent = ""; }, 2000);
  });
  pre.replaceWith(box);
  if (name) {
    const over = document.createElement("span");
    over.className = "file";
    over.textContent = name[1];
    box.append(over);
  }
  if (FILES.test(code.className)) box.classList.add("bt");
  box.append(pre, button);
}

// On a phone a table of words becomes a list, each cell under its column's name.
for (const table of document.querySelectorAll("main table")) {
  const names = [...table.querySelectorAll("thead th")].map((th) => th.textContent);
  if (names.length < 3) continue;
  for (const row of table.querySelectorAll("tbody tr"))
    [...row.children].forEach((cell, i) => { if (i) cell.dataset.name = names[i]; });
}

// A box wider than the page scrolls by keyboard too, once it can be reached with Tab.
for (const box of document.querySelectorAll("main :is(.table-wrapper, .wide pre)")) {
  if (box.scrollWidth <= box.clientWidth) continue;
  box.tabIndex = 0;
  box.setAttribute("role", "region");
  box.setAttribute("aria-label", box.localName === "pre" ? "Code" : "Table");
}

// The page list: beside the text on a wide screen, behind a button on a small one.
const pages = document.getElementById("mdbook-sidebar");
const toggle = document.getElementById("pages-toggle");
const show = (open) => {
  pages.classList.toggle("open", open);
  toggle.setAttribute("aria-expanded", open);
};
toggle.addEventListener("click", () => show(!pages.classList.contains("open")));
pages.addEventListener("click", (e) => { if (e.target.closest("a")) show(false); });
