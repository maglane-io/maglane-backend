# Contributing to maglane-backend

Thank you for helping with Maglane. This repository holds the Go API, jobs, proxy checker, scraper and rotating proxy listeners.
The [contributing guide](https://maglane.io/docs/contributing/) explains which
repository owns which change and what a reviewable pull request contains.

## Before you open a pull request

- Open an issue or a discussion first for larger changes, so the approach can be agreed on.
- Keep the change focused and describe the behavior before and after it.
- Run the checks for this repository and mention the results:

  ```bash
  go test ./... -count=1
  go test -race ./... -count=1
  go vet ./...
  go build ./cmd/maglane
  ```

  The [testing guide](https://maglane.io/docs/contributing/testing/#backend) explains what each check covers.

## License

Maglane is licensed under the GNU Affero General Public License, version 3. See [LICENSE](LICENSE).
