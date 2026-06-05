package generator

import "strings"

// inferred returns a value chosen from the field name and optional format hint,
// or nil if no rule matches (caller falls back to type-based generation).
func (g *Generator) inferred(name, format string) any {
	n := strings.ToLower(name)
	switch {
	case format == "uuid" || strings.HasSuffix(n, "id") && (strings.Contains(n, "uuid") || strings.Contains(n, "guid")):
		return g.faker.UUID()
	case format == "email" || strings.Contains(n, "email"):
		return g.faker.Email()
	case format == "date-time" || format == "date" || strings.HasSuffix(name, "At") || strings.Contains(n, "date") || strings.Contains(n, "time"):
		return g.faker.Date().Format("2006-01-02T15:04:05Z07:00")
	case strings.Contains(n, "price") || strings.Contains(n, "amount") || strings.Contains(n, "cost"):
		return g.faker.Price(1, 10000)
	case strings.Contains(n, "firstname"):
		return g.faker.FirstName()
	case strings.Contains(n, "lastname"):
		return g.faker.LastName()
	case strings.Contains(n, "phone"):
		return g.faker.Phone()
	case strings.Contains(n, "country"):
		return g.faker.Country()
	case strings.Contains(n, "city"):
		return g.faker.City()
	case n == "name" || strings.HasSuffix(n, "name"):
		return g.faker.Name()
	case strings.Contains(n, "url") || strings.Contains(n, "uri"):
		return g.faker.URL()
	default:
		return nil
	}
}
