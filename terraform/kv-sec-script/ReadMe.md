
# Key Vault Secrets Management

## Setup

Make the script executable:
```bash
chmod +x kv-set-if-exists.sh
```

## Usage

### Prerequisites

You need to provide a `secrets.env` file with the following format:

```bash
secret-name1="value"
secret-name2="value"
```

**Note:** Comment out any lines you want to skip in `secrets.env` with `#`

### Development Environment

```bash
./kv-set-if-exists.sh insights360-dev-kv secrets.env
```

### Production Environment

```bash
./kv-set-if-exists.sh insights360-prod-kv secrets.env
```

### Dry Run

Preview changes without applying them:
```bash
DRY_RUN=1 ./kv-set-if-exists.sh insights360-dev-kv secrets.env
```
