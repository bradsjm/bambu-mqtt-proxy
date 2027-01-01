# Camera wall design

The camera wall at `/camwall` answers three questions for each printer: what is it doing, does it need me, and when will it finish? This document describes the design. [Camera wall architecture](docs/wall-architecture.md) describes the code.

## Views

| View | Use | Content |
|---|---|---|
| Wall | Everyday use on any screen | One tile per printer with the camera, time left, readings, filament and controls |
| Full screen | A shared display across the room | The same printers with large finish times. Controls open on request. |
| Printer detail | One printer | Camera and readings on the left, a panel with **Now**, **Job** and **History** on the right |

- Select a camera to open the printer detail. Select it again, choose **All printers** or press Escape to return to the previous view, scroll position and focus.
- The full screen button uses browser full screen where it is available. Other browsers, such as Safari on iPhone, fill the page with the same layout. `?kiosk=1` starts in this layout without wall buttons.
- Full screen shows every printer and ignores the filters, because nobody may be there to clear them.
- The header states which printers need attention and which print finishes next. Filters appear with four or more printers, or while a filter is active. Only states with a printer have a filter.

## Camera overlay

- Two capsules at the top show the printer and its state. While the printer prepares, the state names the operation, for example **Heating bed**.
- The print name, layer and percentage sit at the bottom above the progress bar. Shade covers only the area behind this text.
- Capsules and shade stay dark in both themes because they sit on a photograph.

## Color

| Color | Meaning |
|---|---|
| Green | Printing |
| Blue | Preparing |
| Solid amber | Paused, or a problem that needs attention |
| Solid red | Over-temperature stop, and the button that confirms Stop |
| Filament colors | Spools and planned material only |

Never lay a thin tint of amber or a filament color over a dark surface. It turns brown.

In full screen, a serious fault, or any problem on a paused print, fills the panel with amber and replaces the finish time. An over-temperature stop uses red.

## Values

Do not show a number that needs interpretation without a scale beside it.

| Reading | Scale |
|---|---|
| Nozzle, bed, chamber | Heat bar from blue to red on a fixed range: 0–300°, 0–120° and 0–60°. A mark shows the target. |
| Power | Trend line from zero. The page keeps up to five minutes of readings. |
| Gadget score | A word and ten segments: 1–3 poor, 4–5 fair, 6–10 good. A score older than two minutes fades while Gadget monitors. |
| Fans | Level bar |
| Wi-Fi | A word and four signal bars |
| Filament left | Partial strip or ring. A full strip or solid disc means that the printer reports no amount. |

- Every measured value goes through a formatter in `web/wall/src/format.ts`. Temperatures, power, percentages and minutes are whole numbers. Weights below 10 g, filament lengths and chamber rates keep one decimal place. Nozzle sizes and layer heights keep up to two.
- A missing value shows a dash, never zero. A module that is not installed has no reading.
- A time on another day names the day. An ended print shows when it ended.
- Present printer, slicer and Gadget identifiers as words.

## Behavior

- A sent command, a printer report and a finished recovery are different events. Controls stay disabled until a report confirms the command or 15 seconds pass. The result replaces the finish time until then.
- Stop asks once, in place of the controls. **Keep printing** takes the focus and covers the column of the Stop button, so a double tap cannot stop a print. The question closes if the printer or its job changes.
- Selecting a problem opens the full report with codes and reference links. It never sends a command by itself.
- When status updates stop or a printer disconnects, the camera and scales fade and all controls are disabled. Text keeps its contrast.
- An over-temperature stop removes the finish time. Its message stays at the top of every view and dialog, regardless of filters.
- Printers keep their manual order. Drag the grip or use the arrow keys to move one. **Sort printers automatically** puts problems first, then the earliest finish, and waits while someone uses the wall.

## Layout and access

- Tiles are at least 310 px wide by default and share the full width. A single tile stays small enough to show its camera and controls together. The **Small** and **Large** sizes use 280 px and 460 px.
- Above 900 px, full screen fits every printer on the display. Its text follows the tile size, and short tiles leave out the readings.
- Printer detail stacks below 656 px and keeps the controls at the bottom of the window.
- Keep text contrast at WCAG AA, visible keyboard focus and controls at least 40 px high. State never depends on color alone.
- Announce changes to state, problems and commands, not measurements. Remove movement under reduced motion.
