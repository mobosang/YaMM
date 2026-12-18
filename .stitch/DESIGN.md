# YaMM — Yggdrasil & Sacred Timeline Design System (`DESIGN.md`)

## 1. Visual Atmosphere & Design Philosophy
Inspired by the **Loki Season 2** finale — where the **Sacred Timeline** (molten woven champagne-gold strands) converges into **Yggdrasil, the World Tree of Time** (deep Asgardian bioluminescent emerald & living jade branches) — rendered in serene, high-craft frosted optical glass.

- **Density:** Balanced Technical Workbench (`6/10`) — spacious enough to breathe inside floating glass workspaces, crisp enough for media archive tables, STRM plans, and live logs.
- **Variance:** Refined Asymmetric (`6/10`) — break away from generic 3-equal-card admin templates using split operational headers, asymmetric metric rails, and timeline-branch visual dividers.
- **Motion:** Fluid Cinematic (`7/10`) — spring-damped liquid glass bloom, gentle emerald/gold breathing indicators for live tasks, zero frantic flashes.

## 2. Calibrated Color Palette (Loki S2 Yggdrasil × Sacred Timeline)

### Dark Mode — Yggdrasil Sanctum (Default)
- **Void Obsidian-Pine (`#060B0A`):** Deep cosmic canvas and ambient backdrop (never pure `#000000`).
- **Smoked Jade-Obsidian Glass (`#0B1413` at 84% opacity, `backdrop-blur-2xl`):** Floating workspace container surface with subtle emerald-tinted shadow.
- **Elevated Canopy Surface (`#101D1B` at 78% opacity):** Nested cards, scheme panels, and table headers.
- **Subtle Branch Divider (`rgba(167, 243, 208, 0.10)`):** Hairline borders separating rows, form groups, and sections; active borders shift to warm gold (`rgba(245, 197, 99, 0.36)`).
- **Yggdrasil Emerald (`#34D399` / `#10B981`):** Primary living accent — active timeline nodes, healthy/synced badges, living branch connectors, progress fills, and focus rings.
- **Sacred Timeline Gold (`#F0C264` / `#D49B35`):** Signature ceremonial highlight — primary CTA buttons (`立即扫描`, `加入转存队列`), active tab indicators, and active node breathing rings.
- **Warm Ivory Ink (`#F4F2EA`):** Primary typography — high-contrast warm off-white that harmonizes with both emerald and gold.
- **Muted Moss-Slate (`#8BA39B`):** Secondary labels, metadata captions, and table column headers.
- **Prune Amber / Alert (`#F59E0B` / `#F87171`):** TVA branch-pruning warnings (`待审核`, `淘汰清理`, expired auth).

### Light Mode — Sunlit Yggdrasil Pearl
- **Porcelain Jade-Mist (`#F4F7F5`):** Airy light canvas with whisper-soft warm gold & pale sage atmospheric depth.
- **Frosted Pearl Glass (`rgba(255, 255, 255, 0.86)`, `backdrop-blur-2xl`):** Floating workspace shell.
- **Royal Asgardian Emerald (`#047857`):** High-contrast emerald accent for active states, badges, and progress bars.
- **Antique TVA Brass Gold (`#B57D1E`):** Refined warm gold primary actions and active timeline highlights.
- **Deep Pine Ink (`#11201C`):** Crisp primary text.
- **Muted Sage-Gray (`#5A6E67`):** Secondary labels and metadata.

## 3. Typographic Architecture
- **UI Sans:** `Geist`, `"PingFang SC"`, `"Microsoft YaHei"`, sans-serif (strictly NO `Inter`, NO generic serifs).
- **Monospace Telemetry:** `JetBrains Mono`, `Geist Mono`, monospace — mandatory for ALL numbers, TMDB IDs, file sizes, transfer quotas, CD2 request rates, timestamps, and cloud paths (`tabular-nums`).
- **Scale & Restraint:** Section titles `18px–20px` semibold with tight tracking (`-0.02em`); table/body `13px–14px` with relaxed line-height; micro-badges `11px` medium.

## 4. Component Styling
- **Floating Workspace Shell:** Rounded `24px–26px` frosted obsidian-jade glass suspended over the blurred 3D Sacred Timeline Ring, featuring a top hairline emerald-to-gold gradient edge highlight and the **Cross-Bubble Timeline Portal** pill bar (`← 上游 | ● 当前 | 下游 → | 分支 ↗`).
- **Primary Buttons:** Burnished Sacred Timeline Gold (`#F0C264` in dark / `#047857` or `#B57D1E` in light) with crisp dark ink, tactile `active:scale-[0.98]` feedback, no garish neon outer glow.
- **Secondary / Ghost Buttons:** Translucent jade-tinted glass surface (`rgba(52, 211, 153, 0.08)`) with hairline emerald/ivory border.
- **Cards & Panels:** Used sparingly to establish clear operational zones; high-density log/record views prefer clean horizontal hairline dividers and generous row padding over nested box-in-box clutter.
- **Status Pills & Badges:** Subtle translucent fills with a `6px` dot — Yggdrasil Emerald for synced/online/archived, Sacred Gold for active/upgraded/wash, Prune Amber for pending review/cleanup, Crimson for errors.
- **Inputs & Switches:** Recessed dark-jade glass inputs (`#08100F`), clear top labels, crisp emerald-gold focus border (`1px`), smooth spring toggle switches.

## 5. Layout Principles
- **Zero Sidebar Inside Workspaces:** Navigation between modules uses the top Cross-Bubble Timeline Portal or returning to the 3D Sacred Timeline Ring.
- **Asymmetric Operational Hierarchy:** Avoid repetitive 3-equal-box rows. Pair a prominent primary focal panel (e.g., live pipeline status or active scheme workbench) with a sleek secondary telemetry rail.
- **Generous Whitespace & Scannable Tables:** Single-line crisp filenames with monospace metadata, clear badge alignment, sticky table headers inside scrollable glass containers.

## 6. Explicit Anti-Patterns (Banned)
- No pure black (`#000000`) or generic flat gray Bootstrap/shadcn default cards.
- No AI purple/blue neon glow clichés.
- No `Inter` font, no emojis in UI chrome.
- No overlapping text or crowded box-inside-box-inside-box nesting.
- No fake fabricated uptime/SLA numbers.
