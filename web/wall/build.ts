export {}

/** Encode local assets without runtime requests. */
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
/** Put the local Tabler release after Tailwind's reset, before layout utilities. */
const tabler = (await Bun.file('node_modules/@tabler/core/dist/css/tabler.min.css').text())
  .replace('@charset "UTF-8";', '')
  .split('/*# sourceMappingURL=')[0]
/** Limit the embedded icon set to symbols used on the wall. */
const names =
  'dots-six-vertical lightbulb gauge pause play stop wrench arrow-left arrow-right arrow-counter-clockwise warning-octagon info gear-six eye'.split(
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
/** Bundle each entry independently; production never imports the fixtures. */
for (const simulator of [true, false]) {
  // Bun includes only the selected entry's dependency graph.
  const result = await Bun.build({
    entrypoints: [simulator ? 'src/simulator.tsx' : 'src/main.tsx'],
    target: 'browser',
    minify: true,
    define: simulator ? { fixtureImages: JSON.stringify(frames) } : {},
  })
  if (!result.success) throw new AggregateError(result.logs)
  /** Include the variable font in each page. */
  const font = await data(
    'node_modules/@fontsource-variable/mona-sans/files/mona-sans-latin-wght-normal.woff2',
    'font/woff2',
  )
  /** Distribute license text with the embedded code, font and icons. */
  let notices = '@tabler/core\n' + (await Bun.file('Tabler.LICENSE').text()) + '\n'
  for (const name of [
    'preact',
    '@microcharts/react',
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
  /** The simulator cannot fetch. The pilot uses only the serving origin. */
  const html = `<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; connect-src ${simulator ? "'none'" : "'self'"}; img-src ${simulator ? 'data:' : "'self' blob: data:"}; font-src data:; script-src 'unsafe-inline'; style-src 'unsafe-inline'; form-action 'none'; base-uri 'none'">
<title>Printer wall${simulator ? ' · Simulator' : ''}</title>
${simulator ? '' : '<link rel="icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/apple-touch-icon.png">'}
<style>@layer theme,base,tabler,utilities;@layer tabler{${tabler}}@font-face{font-family:Mona;src:url(${font});font-weight:200 900;font-display:swap}${css.stdout.toString().replace(/<\/style/gi, '<\\/style')}</style>
<body><svg width="0" height="0" style="position:absolute" aria-hidden="true">${symbols}</svg><main></main>
<script type="module">${(await result.outputs[0].text()).replace(/<\/script/gi, '<\\/script')}</script>
<!--${notices.replace(/[ \t\r]+$/gm, '').replaceAll('--', '- -')}--></body></html>`
  await Bun.write(simulator ? 'dist/simulator.html' : '../../internal/camera/wall-next.html', html)
}
