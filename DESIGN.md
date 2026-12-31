# Printer wall and Focus design

The goal is to let an operator spot a problem across the room, then inspect one printer without losing sight of the fleet. This specification describes the [printer wall pilot](docs/wall-architecture.md), not the current `/camwall` page.

## Operator decisions

- Keep the camera central. Show the real frame without tint, synthetic overlays on the part or invented live status.
- Change information in place. The camera, context, readings and actions keep their positions during updates.
- Use the reported active filament for the working accent. Drain it on pause. Use a red instruction block for an urgent fault.
- Show recovery as separate steps. A sent command, a loaded spool, a cleared issue and resumed printing are different observations.

Use the wall to answer: what is happening, does it need me, and when will it finish? Use focus to explain why and act on the evidence. No third dashboard or permanently open tile drawers.

## Wall and focus

- **Wall:** show fleet counts and filters, settings and the optional Auto-arrange switch. Use one panel per printer. Count attention separately from the printer state. Filters combine by union. Show a "Clear filters" action when no printers match. Distinguish no configured printers from no matches and no status yet.
- **Order:** default to saved manual order, then unseen serials in response order. A dedicated grip supports pointer, touch and arrow-key movement. While Auto-arrange is on, disable manual reordering. Sort by urgency first, then active prints by earliest estimated finish, then remaining printers. Unknown finish comes last within active prints. Break ties by manual order. Freeze order during hover, touch, drag, keyboard interaction or an open dialog. Apply the latest order once interaction ends. Never change a pending action's target.
- **Focus:** select the camera for Printer, Details for Job or a spool for Filament. Reuse the panel and its data. Show a Wall back button, a named printer switcher with progress rings and issue symbols, and one selected printer. Select from the whole fleet without changing the saved filter. The switcher needs no extra feed. Scroll it horizontally on narrow screens. Keep the active printer visible. Escape closes the top dialog first, then returns to the wall. Restore focus to the original spool or camera, along with the saved filter, order and scroll position. If the printer disappears, return to the wall and announce the change.
- **Layout:** use 12 px outer padding and gutters. Use `repeat(auto-fill,minmax(min(100%,300px),1fr))` by default. Center a lone column up to 480 px. Tile size preferences change the minimum to 280 or 460 px for small or large. At default size expect 1/2/2/4/6 columns at 390/656/936/1280/1920 px respectively. Stack focus below 936 px. At 936 px and above place the five-tab inspector in a 360 px right column. Let the camera take the remaining width. Keep the hardware line below the focused panel. Stack tab content inside narrow inspectors, regardless of viewport.
- **Camera:** compact aspect ratio 1.72:1. Use 16:9 in desktop focus. Fit the whole frame in focus, with dark letterboxing. Reserve the box before loading. Keep name/model and state capsules at the top corners. Show job and layer bottom left, percentage bottom right. Use dark backing at least 70% opaque behind overlaid text. Mark stale frames with their age. If no frame is available, show the reason and retry state in the same box.
- **Geometry:** use 14 px corners and a subtle border. At 624 px or wider, put context and readings in one row at least 84 px high. On narrower panels, stack context above readings. Reserve 72 px for actions. Use 68 px for actions in Focus. Keep four reading positions and three action positions. Reserve width for 100%, the longest speed label, multi-day durations and unknown times. Keep full names accessible. Let enlarged text wrap. Never clip emergency instructions. Place fleet emergencies outside the panel.
- **Type and color:** use Tabler controls and surfaces, local Mona Sans with tabular digits and Phosphor icons. Follow the system theme. On narrow panels, tint the context strip with 22% active filament color except for the adhesion reminder. Keep the camera and text independent of the filament. Use white on red for urgent faults and dark text on amber for warnings. A red spool is not an alarm.
- **Feeders:** place four numbered positions per AMS above the camera. Allow at least 105 px on the wall and 140 px in Focus. Align the external spool with the four AMS positions in a separate, equally wide column behind a divider. Stack multiple units beside one external spool. Let names wrap. Omit unavailable quantities, temperature and humidity. Show color, material and known remaining percentages. Use stripes for an unknown quantity and a dashed outline for an empty slot. Inspecting a slot never changes the active feeder. Its LED pulses green during printing, stays amber when paused and turns red on a slot fault. Dim offline reels and turn off their LEDs.
- **Indicators:** keep the state label beside the LED. Use green for printing, blue for preparation, amber for pause and red for urgent faults. Disable pulses under reduced motion. Show current measurements in larger type than targets. For nozzle and bed readings with a positive target, fill a 5 px track in proportion to the actual temperature divided by the target. Keep the blue end of the gradient for low temperatures. Round wall measurements to whole numbers and detailed measurements to at most one decimal place. Preserve nozzle diameter.
- **Interaction:** use 44 px minimum hit areas, visible keyboard focus and text alternatives for icons. Use native buttons and modal confirmation. Implement the ARIA tab pattern with one tab stop, arrows, Home and End. Keep focus and selected tab through polls and stage changes. Announce changes to alerts, command outcomes and connection, not telemetry ticks. Use 150–200 ms transform or opacity transitions for progress, selection, movement and zoom. Interrupt on newer state. Do not delay alerts. Remove transitions under reduced motion. Maintain WCAG AA contrast, including 3:1 for essential graphics.

## Panel slots by operator task

For an observed material change, retain the previous color on the completed edge. Start a new segment at the observed progress. Never reconstruct earlier colors from past events or 3MF metadata. A late join starts with a neutral past segment. Hatch paused progress and keep the last percentage.

The final two readings default to chamber temperature and power draw (W). Replace unavailable readings in order with bed, nozzle, layer or remaining filament values not already shown. If none apply, reserve the cell with a dash. Do not substitute zero for missing data. Use 68 × 16 px sparklines for chamber temperature and power. Below 332 px, substitute arrows for rising, falling or stable readings. In Printer, put 78 × 18 px traces and five-minute low and high values beside the current readings.

| Operator task | Camera and context | First two readings | Primary action |
|---|---|---|---|
| Choose a printer | Idle, loaded swatches and nozzle diameter. No fake 0% or clear-bed claim. | Nozzle, bed | Details |
| Verify a job | Current preview, required bed surface. Do not claim the installed plate type is verified. Show slicer warnings with the job. | Nozzle, bed | Details |
| Wait for heat or calibration | Reported stage and latest plate check. The rack identifies the selected filament. | Nozzle, bed | Details |
| Watch layer 1 | Show **Check adhesion** with the readings. Keep the first-layer estimate in Job. | Nozzle, bed | Pause if offered |
| Monitor production | Job, layer, percentage, start, time left and local finish including day rollover. | Active material/slot, Gadget status and score age | Pause |
| Change material | Name the operation. Show the selected slot, not a prediction of the next extrusion. | Nozzle, bed | Pause if offered |
| Resolve an issue | Keep actual motion state. Replace timing with the reason and next action. | Affected slot or sensor, related value | How to fix |
| Wait while paused | Neutral progress, no advancing finish estimate. Show unresolved reason or the reported loaded slot. | Material, bed | Resume if offered |
| Wait for resumption | Retain pending feedback until the printer reports running. Restore color and current estimate then. | Production readings | Pause |
| Collect or diagnose | Distinguish finished, failed, canceled and unknown end. Show actual end or upper bound, plus bed temperature. | Nozzle, bed | Details |
| Return to idle | Use reported state. Removal is a simulator step, not a sensor event. | Idle readings | Details |

Light and current speed keep the second and third positions. Use a pressed state for light and a four-profile menu for speed. Disable unavailable controls. In focus, Details selects Job. Keep Stop print separate in the hardware line. From the wall, opening the camera enters Focus, where Stop print is directly accessible without a menu. Require one confirmation showing the printer and job name. How to fix opens an issue dialog in either view. Show the full cause, affected part, reported intervention, next action and available reference links. Closing the dialog sends no command. Never add Start, Collect or simulated reload to the live wall.

**Exceptions:** thermal trips override both views, filters and dialogs with a persistent fleet notice naming the source and reporting actual command outcomes. Keep concurrent conditions accessible. Mark stale proxy data or an offline printer before presenting old readings. Then prioritize serious faults, unconfirmed automatic interventions, user action, warnings, inspection loss and routine information. Show one leading issue and a count linking to all findings. Keep ordinary pauses neutral. Keep showing the actual printer state during an alert. Do not dismiss an alert when clicked.

## Focus information architecture

Show nozzle diameter and type, Wi-Fi signal in dBm and Stop print in the hardware line. Keep it below the camera panel in the left column on desktop. In stacked Focus it separates the panel from the tabs. Use five underlined tabs at least 44 px high. Open Printer by default. Remember each printer's tab when switching printers in Focus. Keep all five tabs. Show unavailable data explicitly without claiming a check passed.

| Tab | Always accessible when supplied | Expand on demand |
|---|---|---|
| Printer | Temperatures and targets, four fan speeds, accessory links, chamber trend/rate, power, hardware, speed and camera state. | Serial, SD card, sensor, light, native inspection flags, timelapse, report/frame ages, link to `/config` for safety and notification settings |
| Job | Current or last 3MF render, plate name and index, required bed surface and elapsed time. Slice and first-layer estimates in human units (for example, 11 min 41 sec), object count, weight, material colors, grams, meters and warnings. | Object names/counts, layer height, infill, supports, source, designer, title, description, license, retrieval time |
| Filament | Every AMS unit and slot, temperature, humidity percentage, active/empty/unknown state, remaining percentage, external spool and affected slots. | Selected spool brand, material, color and nozzle range. Keep selection separate from active filament. |
| Checks | Gadget monitoring, score (1–10) with age, inspected layer, next check, toggle scope, latest plate occupancy check and first-layer result. | Clarity, thresholds, findings, warning versus intervention, request outcome, fallback, processing, suspension and reason |
| Activity | All current issues with issue codes and reference links, then newest events first | Up to 50 in-memory entries. Keep full text, timestamps, severity and links. |

## Design acceptance checks

| Check | Required result |
|---|---|
| Geometry | At 320, 360, 390, 430, 656, 728, 936, 1280 and 1920 px compare the four regions across scenarios. No movement beyond 1 CSS px at fixed density and text size. Include delayed fonts, long labels, 100%, overnight estimates, both themes and reduced motion. Separately verify wrapping and access at 200% text size. |
| Interaction | Keyboard and touch reach all controls. Tabs, scroll and focus survive polling. Cancel sends nothing. Auto-arrange freezes during interaction. Alerts cannot retarget a command. |
| Evidence | Cover missing modules, unknown contributions, stale camera, lost polls, stale tokens, changed jobs, active warnings, reload while paused, late responses, Stop supersession and recovery. Fixtures make no live requests. |
