# yadisk-downloader

Bulk downloader for public [Yandex Disk](https://disk.yandex.com) share links, written in Go.

Yandex Disk won't let you download a large shared folder in one go — it forces you to save files one by one. This tool automates that: paste a public link, and it recursively downloads every file with the folder structure preserved.

Built on the official [Yandex Disk public API](https://yandex.ru/dev/disk-api/doc/ru/) — no OAuth token or account required, works with any public link.

## Features

- **Recursive** — walks nested folders, keeps the directory structure locally
- **Resumable** — interrupted downloads continue where they left off (HTTP `Range`), even across restarts; re-running the command picks up right where it stopped
- **Retry-safe** — up to 6 attempts per file with backoff, fresh download URL requested on each attempt
- **Disk space check** — verifies free space before starting and refuses to run if a 50 GB folder won't fit into 10 GB of free space
- **Parallel** — downloads 4 files at a time
- **Live progress** — overall progress with current speed, updated every 2 seconds
- **Idempotent** — already downloaded files (matching size) are skipped; interrupted files sit in `.part` until complete
- **Zero dependencies** — standard library only

## Requirements

- Go 1.22+ (Linux/macOS; Windows is not supported — the disk-space check uses `syscall.Statfs`)

## Build

```bash
git clone <repo-url>
cd yadisk-downloader
go build -o yadisk-downloader .
```

## Usage

```bash
./yadisk-downloader "https://disk.yandex.ru/d/XXXXXXX" ./my-videos
```

Or run without arguments and paste the link when prompted (files land in `./downloads`):

```bash
./yadisk-downloader
```

Example output:

```
Fetching file list...
Files found: 12, total size: 48.3 GB
Saving to: /home/user/my-videos
Disk space OK: need 48.3 GB, available 120.5 GB
[1/12] IMG_4021.MOV
... 3.8 GB / 48.3 GB (7.9%), 42.1 MB/s
```

If the connection drops, just run the same command again — finished files are skipped and partial ones resume.

## Limitations

- Public links only. Password-protected shares are not supported (the public API doesn't expose them).
- Download speed and availability are subject to Yandex Disk's own rate limits for public resources.

## License

MIT
