// adire.js: the resist pattern printed on the indigo band, after adire eleko cloth:
// tiles of concentric rings, stitched crosses and combed lines, drawn once as SVG.
export function adire(cols = 8, rows = 4, size = 110) {
  let out = "";
  for (let r = 0; r < rows; r++) for (let c = 0; c < cols; c++) {
    const x = c * size, y = r * size, cx = x + size / 2, cy = y + size / 2, k = (r * 3 + c) % 4;
    out += `<rect x="${x + 4}" y="${y + 4}" width="${size - 8}" height="${size - 8}" rx="6"/>`;
    if (k === 0) out += [14, 26, 38].map((rr) => `<circle cx="${cx}" cy="${cy}" r="${rr}"/>`).join("") + `<circle cx="${cx}" cy="${cy}" r="3" class="f"/>`;
    else if (k === 1) {
      for (let i = 1; i < 8; i++) out += `<line x1="${x + 12}" y1="${y + i * size / 8}" x2="${x + size - 12}" y2="${y + i * size / 8}" stroke-dasharray="${i % 2 ? "2 5" : "none"}"/>`;
    } else if (k === 2) {
      out += `<path d="M${x + 14} ${y + 14}L${x + size - 14} ${y + size - 14}M${x + size - 14} ${y + 14}L${x + 14} ${y + size - 14}" stroke-dasharray="3 4"/>`;
      for (const [dx, dy] of [[0, -30], [30, 0], [0, 30], [-30, 0]]) out += `<circle cx="${cx + dx}" cy="${cy + dy}" r="7"/>`;
    } else {
      for (let i = 0; i < 4; i++) out += `<path d="M${x + 14} ${y + 22 + i * 20}q${(size - 28) / 4} -12 ${(size - 28) / 2} 0t${(size - 28) / 2} 0"/>`;
    }
  }
  return `<svg class="adire" viewBox="0 0 ${cols * size} ${rows * size}" preserveAspectRatio="xMaxYMid slice" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.6">
    <style>.f{fill:currentColor}</style>${out}</svg>`;
}
