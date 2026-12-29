
# Groupfinder

A simple Go tool that scans Roblox group IDs to hunt down unowned roblox groups, that aren't locked.
  
If you've ever tried finding claimable groups manually, you know how painful it is. This tool automates the digging and keeps track of everything for you so you don't waste time re-checking the same IDs over and over.
  
## Setup & Installation

You'll need [Go](https://go.dev/dl/ "null") installed on your machine to build and run this.
### Linux / macOS

```
mkdir -p ~/Roblox-Groups && cd ~/Roblox-Groups
git clone https://github.com/LuminousCrystal/roblox-unowned-group-finder.git
cd roblox-unowned-group-finder
go build -o groupfinder
./groupfinder
```

### Windows (PowerShell)

```
mkdir -Force ~/Roblox-Groups; cd ~/Roblox-Groups
git clone https://github.com/LuminousCrystal/roblox-unowned-group-finder.git
cd roblox-unowned-group-finder
go build -o groupfinder.exe
.\groupfinder.exe
```

## How It Works

Scanning takes time, so `groupfinder` is built to be stopped and resumed whenever you need:

- **Auto-Resume:** Every checked ID gets saved to `done.txt` inside your `results` folder. Next time you run the tool, it picks up right where it left off.
- **Smart Retries:** If a request fails or times out, that ID isn't marked as done—it'll automatically be retried on your next run.
- **Changing Filters:** If you tweak your search filters, run the tool with the `-fresh` flag so it doesn't skip IDs based on your old criteria.
- **Stopping Cleanly:** Press `Ctrl+C` once when you want to stop. It'll wrap up nicely without losing your progress.

## Flags & Configuration

For a complete list of flags and customization options, see [here.](FLAGS.md.)
