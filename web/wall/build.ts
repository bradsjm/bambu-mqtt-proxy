export {}

/** Compile only the simulator entry and inline all assets for offline playback. */
const data = async (path: string, mime: string) =>
  'data:' + mime + ';base64,' + Buffer.from(await Bun.file(path).arrayBuffer()).toString('base64')
/** Build a local image map from the synthetic camera and render fixtures. */
const frames: Record<string, string> = {}
for (const file of Array.from(new Bun.Glob('*.webp').scanSync('frames')).sort())
  frames[file.split('.')[0]] = await data('frames/' + file, 'image/webp')
/** Compile the CSS with no runtime Tailwind dependency. */
const css = Bun.spawnSync(['bun', 'run', 'tailwindcss', '-i', 'src/wall.css', '--minify'], {
  stdout: 'pipe',
  stderr: 'inherit',
})
if (!css.success) throw Error('Tailwind compilation failed')
/** Limit the embedded icon set to symbols used by the simulator. */
const names =
  'dots-six-vertical lightbulb gauge pause play stop wrench arrow-left arrow-right arrow-counter-clockwise warning-octagon info gear-six'.split(
    ' ',
  )
/** Reuse paths rather than duplicating SVG markup on every panel. */
let symbols = ''
for (const name of names) {
  // Only the path data is needed from the licensed local asset.
  const svg = await Bun.file('node_modules/@phosphor-icons/core/assets/bold/' + name + '-bold.svg').text()
  symbols +=
    '<symbol id="' +
    name +
    '" viewBox="0 0 256 256">' +
    svg.slice(svg.indexOf('>') + 1, svg.indexOf('</svg>')) +
    '</symbol>'
}
/** Bundle Preact, the local transport and the shared components. */
const result = await Bun.build({
  entrypoints: ['src/simulator.tsx'],
  target: 'browser',
  minify: true,
  define: { fixtureImages: JSON.stringify(frames) },
})
if (!result.success) throw new AggregateError(result.logs)
/** Include the variable weight range in the offline file. */
const font = await data(
  'node_modules/@fontsource-variable/mona-sans/files/mona-sans-latin-wght-normal.woff2',
  'font/woff2',
)
/** Distribute license text with the embedded code, font and icons. */
let notices = ''
for (const name of [
  'preact',
  'tailwindcss',
  '@phosphor-icons/core',
  '@fontsource-variable/mona-sans',
  '@preact/signals-core',
  '@dnd-kit/dom',
  '@dnd-kit/abstract',
  '@dnd-kit/collision',
  '@dnd-kit/geometry',
  '@dnd-kit/state',
  'motion',
  'motion-dom',
  'motion-utils',
  'framer-motion',
  'tslib',
]) {
  // Packages use three different license extensions.
  const file =
    'node_modules/' + name + '/LICENSE' + (name === 'tslib' ? '.txt' : name.includes('motion') ? '.md' : '')
  notices += name + '\n' + (await Bun.file(file).text()) + '\n'
}
/** Close off all network transports even when opened from a local server. */
const html = `<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; connect-src 'none'; img-src data:; font-src data:; script-src 'unsafe-inline'; style-src 'unsafe-inline'; form-action 'none'; base-uri 'none'">
<title>Printer wall · Simulator</title>
<style>@font-face{font-family:Mona;src:url(${font});font-weight:200 900;font-display:swap}${css.stdout.toString().replace(/<\/style/gi, '<\\/style')}</style>
<body><svg width="0" height="0" style="position:absolute" aria-hidden="true">${symbols}</svg><main></main>
<script type="module">${(await result.outputs[0].text()).replace(/<\/script/gi, '<\\/script')}</script>
<!--${notices.replaceAll('--', '- -')}--></body></html>`
await Bun.write('dist/simulator.html', html)
