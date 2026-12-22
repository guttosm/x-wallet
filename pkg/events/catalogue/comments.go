package catalogue

import (
	"bufio"
	"io/fs"
	"regexp"
	"strings"
)

var (
	messageLine = regexp.MustCompile(`^message (\w+) \{`)
	fieldLine   = regexp.MustCompile(`^\s+(?:repeated\s+)?[\w.]+ (\w+) = \d+;`)
)

// Comments reads the comments of the contracts: the one above each message, by its name, and the
// one above each field, by Message.field. The generated code does not keep them.
func Comments(protos fs.FS) (map[string]string, error) {
	comments := map[string]string{}

	err := fs.WalkDir(protos, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".proto") {
			return err
		}

		file, err := protos.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = file.Close() }()

		var pending []string

		message := ""
		scanner := bufio.NewScanner(file)

		for scanner.Scan() {
			line := scanner.Text()
			trimmed := strings.TrimSpace(line)

			switch {
			case strings.HasPrefix(trimmed, "//"):
				pending = append(pending, strings.TrimSpace(strings.TrimPrefix(trimmed, "//")))
				continue
			case messageLine.MatchString(line):
				message = messageLine.FindStringSubmatch(line)[1]
				comments[message] = strings.Join(pending, " ")
			case message != "" && fieldLine.MatchString(line):
				comments[message+"."+fieldLine.FindStringSubmatch(line)[1]] = strings.Join(pending, " ")
			case trimmed == "}":
				message = ""
			}

			pending = nil
		}

		return scanner.Err()
	})

	return comments, err
}
