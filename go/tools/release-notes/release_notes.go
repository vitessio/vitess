/*
Copyright 2021 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path"
	"regexp"
	"sort"
	"strings"
	"text/template"

	"github.com/spf13/pflag"
)

type (
	label struct {
		Name string `json:"name"`
	}

	labels []label

	pullRequestAuthor struct {
		Login string
	}

	pullRequestInformation struct {
		Number int
		Title  string
		Labels labels
		Author pullRequestAuthor
	}

	prsByComponent = map[string][]pullRequestInformation

	prsByType = map[string]prsByComponent

	sortedPRComponent struct {
		Name    string
		PrInfos []pullRequestInformation
	}

	sortedPRType struct {
		Name       string
		Components []sortedPRComponent
	}

	knownIssue struct {
		Number int    `json:"number"`
		Title  string `json:"title"`
	}

	releaseNote struct {
		Version, VersionUnderscore                        string
		Announcement                                      string
		KnownIssues                                       string
		AddDetails                                        string
		PathToChangeLogFileOnGH, ChangeLog, ChangeMetrics string
		SubDirPath                                        string
	}
)

var releaseNotesPath = `changelog/`

const (
	releaseNotesPathGitHub = `https://github.com/vitessio/vitess/blob/main/`
	markdownTemplate       = `# Release of Vitess {{.Version}}

{{- if or .Announcement .AddDetails }}
{{ .Announcement }}
{{- end }}

{{- if and (or .Announcement .AddDetails) (or .KnownIssues .ChangeLog) }}
------------
{{- end }}

{{- if .KnownIssues }}
## Known Issues
{{ .KnownIssues }}
{{- end }}

{{- if .ChangeLog }}
The entire changelog for this release can be found [here]({{ .PathToChangeLogFileOnGH }}).
{{- end }}

{{- if .ChangeLog }}
{{ .ChangeMetrics }}
{{- end }}
`

	markdownTemplateChangelog = `# Changelog of Vitess {{.Version}}
{{ .ChangeLog }}
`

	markdownTemplatePR = `
{{- range $type := . }}
### {{ $type.Name }}
{{- range $component := $type.Components }} 
#### {{ $component.Name }}
{{- range $prInfo := $component.PrInfos }}
 * {{ $prInfo.Title }} [#{{ $prInfo.Number }}](https://github.com/vitessio/vitess/pull/{{ $prInfo.Number }})
{{- end }}
{{- end }}
{{- end }}
`

	markdownTemplateKnownIssues = `
{{- range $issue := . }}
 * {{ $issue.Title }} #{{ $issue.Number }} 
{{- end }}
`

	prefixType        = "Type: "
	prefixComponent   = "Component: "
	lengthOfSingleSHA = 40
)

func (rn *releaseNote) generate(rnFile, changelogFile *os.File) error {
	var err error
	// Generate the release notes
	rn.PathToChangeLogFileOnGH = releaseNotesPathGitHub + path.Join(rn.SubDirPath, "changelog.md")
	if rnFile == nil {
		rnFile, err = os.OpenFile(path.Join(rn.SubDirPath, "release_notes.md"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
		if err != nil {
			return err
		}
	}

	t := template.Must(template.New("release_notes").Parse(markdownTemplate))
	err = t.ExecuteTemplate(rnFile, "release_notes", rn)
	if err != nil {
		return err
	}

	// Generate the changelog
	if changelogFile == nil {
		changelogFile, err = os.OpenFile(path.Join(rn.SubDirPath, "changelog.md"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
		if err != nil {
			return err
		}
	}
	t = template.Must(template.New("release_notes_changelog").Parse(markdownTemplateChangelog))
	err = t.ExecuteTemplate(changelogFile, "release_notes_changelog", rn)
	if err != nil {
		return err
	}
	return nil
}

func loadKnownIssues(release string) ([]knownIssue, error) {
	idx := strings.Index(release, ".")
	if idx > -1 {
		release = release[:idx]
	}
	label := "Known issue: " + release
	out, err := execCmd("gh", "issue", "list", "--repo", "vitessio/vitess", "--label", label, "--json", "title,number")
	if err != nil {
		return nil, err
	}
	var knownIssues []knownIssue
	err = json.Unmarshal(out, &knownIssues)
	if err != nil {
		return nil, err
	}
	return knownIssues, nil
}

func loadMergedPRsAndAuthors(name string) (pris []pullRequestInformation, authors []string, err error) {
	out, err := execCmd("gh", "pr", "list", "-s", "merged", "-S", "milestone:"+name, "--json", "number,title,labels,author", "--limit", "5000")
	if err != nil {
		return
	}

	err = json.Unmarshal(out, &pris)
	if err != nil {
		return nil, nil, err
	}

	return pris, distinctAuthors(pris), nil
}

// loadPRsAndAuthorsFromFile reads the pull requests of a release from a JSON
// file instead of asking GitHub for the pull requests of a milestone. The file
// holds an array with the same fields that `gh pr list --json
// number,title,labels,author` prints.
func loadPRsAndAuthorsFromFile(file string) (pris []pullRequestInformation, authors []string, err error) {
	content, err := os.ReadFile(file)
	if err != nil {
		return nil, nil, err
	}

	err = json.Unmarshal(content, &pris)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot parse %s: %w", file, err)
	}

	return pris, distinctAuthors(pris), nil
}

// distinctAuthors returns the sorted list of distinct authors of the given
// pull requests, without the bots: `gh pr list` prints the login of a GitHub
// App as app/<slug>.
func distinctAuthors(pris []pullRequestInformation) (authors []string) {
	authorMap := map[string]bool{}
	for _, pri := range pris {
		login := pri.Author.Login
		if strings.HasPrefix(login, "app/") {
			continue
		}
		if ok := authorMap[login]; !ok {
			authors = append(authors, login)
			authorMap[login] = true
		}
	}
	sort.Strings(authors)
	return authors
}

func execCmd(name string, arg ...string) ([]byte, error) {
	out, err := exec.Command(name, arg...).Output()
	if err != nil {
		execErr, ok := err.(*exec.ExitError)
		if ok {
			return nil, fmt.Errorf("%s:\nstderr: %s\nstdout: %s", err.Error(), execErr.Stderr, out)
		}
		if strings.Contains(err.Error(), " executable file not found in") {
			return nil, errors.New("the command `gh` seems to be missing. Please install it from https://github.com/cli/cli")
		}
		return nil, err
	}
	return out, nil
}

func groupPRs(pris []pullRequestInformation) prsByType {
	prPerType := prsByType{}

	for _, info := range pris {
		var typ, component string
		for _, lbl := range info.Labels {
			switch {
			case strings.HasPrefix(lbl.Name, prefixType):
				typ = strings.TrimPrefix(lbl.Name, prefixType)
			case strings.HasPrefix(lbl.Name, prefixComponent):
				component = strings.TrimPrefix(lbl.Name, prefixComponent)
			}
		}
		switch typ {
		case "":
			typ = "Other"
		case "Bug":
			typ = "Bug fixes"
		}

		if component == "" {
			component = "Other"
		}
		components, exists := prPerType[typ]
		if !exists {
			components = prsByComponent{}
			prPerType[typ] = components
		}

		prsPerComponentAndType := components[component]
		components[component] = append(prsPerComponentAndType, info)
	}
	return prPerType
}

func createSortedPrTypeSlice(prPerType prsByType) []sortedPRType {
	var data []sortedPRType
	for typeKey, typeElem := range prPerType {
		newPrType := sortedPRType{
			Name: typeKey,
		}
		for componentKey, prInfos := range typeElem {
			newComponent := sortedPRComponent{
				Name:    componentKey,
				PrInfos: prInfos,
			}
			sort.Slice(newComponent.PrInfos, func(i, j int) bool {
				return newComponent.PrInfos[i].Number < newComponent.PrInfos[j].Number
			})
			newPrType.Components = append(newPrType.Components, newComponent)
		}
		sort.Slice(newPrType.Components, func(i, j int) bool {
			return newPrType.Components[i].Name < newPrType.Components[j].Name
		})
		data = append(data, newPrType)
	}
	sort.Slice(data, func(i, j int) bool {
		return data[i].Name < data[j].Name
	})
	return data
}

// releaseSummary reads the summary of the release. A summary.md usually
// starts with the same "# Release of Vitess vX.Y.Z" heading that the release
// notes start with, so that heading is dropped from the summary rather than
// repeated.
func releaseSummary(summaryFile, version string) (string, error) {
	contentSummary, err := os.ReadFile(summaryFile)
	if err != nil {
		return "", err
	}
	summary := string(contentSummary)
	heading := "# Release of Vitess " + version
	first, rest, _ := strings.Cut(summary, "\n")
	if strings.TrimRight(first, " \t\r") == heading {
		summary = strings.TrimLeft(rest, "\r\n")
	}
	return summary, nil
}

func getStringForPullRequestInfos(prPerType prsByType) (string, error) {
	data := createSortedPrTypeSlice(prPerType)

	t := template.Must(template.New("markdownTemplatePR").Parse(markdownTemplatePR))
	var buf strings.Builder
	if err := t.ExecuteTemplate(&buf, "markdownTemplatePR", data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func getStringForKnownIssues(issues []knownIssue) (string, error) {
	if len(issues) == 0 {
		return "", nil
	}
	t := template.Must(template.New("markdownTemplateKnownIssues").Parse(markdownTemplateKnownIssues))
	var buf strings.Builder
	if err := t.ExecuteTemplate(&buf, "markdownTemplateKnownIssues", issues); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func groupAndStringifyPullRequest(pris []pullRequestInformation) (string, error) {
	if len(pris) == 0 {
		return "", nil
	}
	prPerType := groupPRs(pris)
	prStr, err := getStringForPullRequestInfos(prPerType)
	if err != nil {
		return "", err
	}
	return prStr, nil
}

func main() {
	var versionName, summaryFile, pullRequestsFile string
	pflag.StringVarP(&versionName, "version", "v", "", "name of the version (has to be the following format: v11.0.0)")
	pflag.StringVarP(&summaryFile, "summary", "s", "", "readme file on which there is a summary of the release")
	pflag.StringVar(&pullRequestsFile, "pull-requests", "", "JSON file listing the pull requests of the release, to use instead of the pull requests of the version's milestone")
	pflag.Parse()

	// The -version flag must be of a valid format.
	rx := regexp.MustCompile(`v([0-9]+)\.([0-9]+)\.([0-9]+)`)
	// There should be 4 sub-matches, input: "v14.0.0", output: ["v14.0.0", "14", "0", "0"].
	versionMatch := rx.FindStringSubmatch(versionName)
	if len(versionMatch) != 4 {
		log.Fatal("The --version flag must be set using a valid format. Format: 'vX.X.X'.")
	}

	// Define the path to the release notes folder
	majorVersion := versionMatch[1] + "." + versionMatch[2]
	patchVersion := versionMatch[1] + "." + versionMatch[2] + "." + versionMatch[3]
	releaseNotesPath = path.Join(releaseNotesPath, majorVersion, patchVersion)

	err := os.MkdirAll(releaseNotesPath, os.ModePerm)
	if err != nil {
		log.Fatal(err)
	}

	releaseNotes := releaseNote{
		Version:           versionName,
		VersionUnderscore: fmt.Sprintf("%s_%s_%s", versionMatch[1], versionMatch[2], versionMatch[3]), // v14.0.0 -> 14_0_0, this is used to format filenames.
		SubDirPath:        releaseNotesPath,
	}

	// summary of the release
	if summaryFile != "" {
		summary, err := releaseSummary(summaryFile, versionName)
		if err != nil {
			log.Fatal(err)
		}
		releaseNotes.Announcement = summary
	}

	// known issues
	knownIssues, err := loadKnownIssues(versionName)
	if err != nil {
		log.Fatal(err)
	}
	knownIssuesStr, err := getStringForKnownIssues(knownIssues)
	if err != nil {
		log.Fatal(err)
	}
	releaseNotes.KnownIssues = knownIssuesStr

	// changelog with pull requests
	var prs []pullRequestInformation
	var authors []string
	if pullRequestsFile != "" {
		prs, authors, err = loadPRsAndAuthorsFromFile(pullRequestsFile)
	} else {
		prs, authors, err = loadMergedPRsAndAuthors(versionName)
	}
	if err != nil {
		log.Fatal(err)
	}

	releaseNotes.ChangeLog, err = groupAndStringifyPullRequest(prs)
	if err != nil {
		log.Fatal(err)
	}

	// changelog metrics
	if len(prs) > 0 && len(authors) > 0 {
		releaseNotes.ChangeMetrics = fmt.Sprintf(`
The release includes %d merged Pull Requests.

Thanks to all our contributors: @%s
`, len(prs), strings.Join(authors, ", @"))
	}

	if err := releaseNotes.generate(nil, nil); err != nil {
		log.Fatal(err)
	}
}
