# Flags

Running `./groupfinder` with no flags uses the defaults below.

| Flag           | Default     | Description                                               |
| -------------- | ----------- | --------------------------------------------------------- |
| `-start`       | `1000000`   | First group ID to check                                   |
| `-end`         | `5999999`   | Last group ID to check (up to 5,000,000 IDs per run)      |
| `-mode`        | `random`    | Order to check IDs: `random` or `sequential`              |
| `-rate`        | `1`         | Maximum requests per second                               |
| `-workers`     | `1`         | Parallel workers (maximum 64)                             |
| `-min-members` | `1`         | Skip groups with fewer members                            |
| `-keywords`    | N/A         | Comma-separated; the group name must contain at least one |
| `-exclude`     | N/A         | Comma-separated; skip names containing any of these       |
| `-out`         | `./results` | Folder for results and resume data                        |
| `-webhook`     | N/A         | Discord webhook URL for each match and a final summary    |
| `-proxies`     | N/A         | Comma-separated proxy URLs (`http`, `https`, `socks5`)    |
| `-config`      | N/A         | YAML or JSON config file; flags override it               |
| `-debug`       | off         | Show error messages                                       |
| `-fresh`       | off         | Forget checked IDs and scan them again                    |

## Examples

```bash
# Scan a small range in order
./groupfinder -start 1000000 -end 1000500 -mode sequential

# Slower scan with errors shown
./groupfinder -rate 0.5 -debug

# Filter by name and size
./groupfinder -keywords "trading,mm2" -exclude "giveaway" -min-members 50
```

## Notes

- Name matching ignores case.
- Run again with the same `-out` folder to resume. Use `-fresh` after changing filters.
- If every proxy is cooling down, requests go out directly from your own IP.
- Press Ctrl+C once to stop.
