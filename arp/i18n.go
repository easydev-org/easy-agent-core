package arp

import (
	"fmt"
	"strings"
)

// L10n is a localized text: language tag -> text (e.g. {"zh": "...", "en": "..."}).
// The manifest keeps the full map in `descriptions`; `description` stays the
// fallback (English) for consumers that do not localize. Core localizes a
// manifest with LocalizeManifest(m, lang) before showing it to an agent, and
// resource handlers use ctx.T(key, args...) with the agent's language.
type L10n map[string]string

// L builds a localized text from en/zh shorthand (extra pairs may be added
// with L10n)..
func L(en, zh string) L10n {
	m := L10n{"en": en}
	if zh != "" {
		m["zh"] = zh
	}
	return m
}

// normalizeLang folds "zh-CN"/"zh_CN"/"ZH" to "zh", everything else to "en".
func normalizeLang(lang string) string {
	l := strings.ToLower(strings.TrimSpace(lang))
	switch {
	case strings.HasPrefix(l, "zh"):
		return "zh"
	case strings.HasPrefix(l, "en"):
		return "en"
	case l == "":
		return "en"
	}
	return l
}

// Pick resolves the best value for lang: exact tag, primary language, then en
// and the empty key. Returns "" when the map has nothing usable.
func (l L10n) Pick(lang string) string {
	if len(l) == 0 {
		return ""
	}
	tag := normalizeLang(lang)
	if v, ok := l[tag]; ok && v != "" {
		return v
	}
	if v, ok := l[strings.Replace(stripRegion(lang), "_", "-", 1)]; ok && v != "" {
		return v
	}
	if v, ok := l["en"]; ok && v != "" {
		return v
	}
	for _, v := range l {
		if v != "" {
			return v
		}
	}
	return ""
}

func stripRegion(lang string) string {
	l := strings.ToLower(strings.TrimSpace(lang))
	if i := strings.IndexAny(l, "-_"); i >= 0 {
		return l[:i]
	}
	return l
}

// pickText returns the localized text, falling back to the plain description.
func pickText(fallback string, m L10n, lang string) string {
	if v := m.Pick(lang); v != "" {
		return v
	}
	return fallback
}

// LocalizeSchema returns a copy of a JSON Schema with every node's
// `descriptions` map (and struct-tag generated descriptions) folded into a
// single `description` for lang, dropping `descriptions`. The plain fallback
// description is kept when no localized value exists.
func LocalizeSchema(schema map[string]any, lang string) map[string]any {
	if schema == nil {
		return nil
	}
	return localizeNode(schema, lang).(map[string]any)
}

func localizeNode(node any, lang string) any {
	switch v := node.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, val := range v {
			if k == "descriptions" {
				continue
			}
			out[k] = localizeNode(val, lang)
		}
		if raw, ok := v["descriptions"]; ok {
			if m := toL10n(raw); len(m) > 0 {
				if s := m.Pick(lang); s != "" {
					out["description"] = s
				}
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = localizeNode(e, lang)
		}
		return out
	case []map[string]any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = localizeNode(e, lang)
		}
		return out
	default:
		return node
	}
}

func toL10n(raw any) L10n {
	switch m := raw.(type) {
	case L10n:
		return m
	case map[string]string:
		return L10n(m)
	case map[string]any:
		out := L10n{}
		for k, v := range m {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
		return out
	}
	return nil
}

// LocalizeManifest returns a copy of the manifest with every description
// resolved for lang (service, resource types, roles, methods, events and
// params/result schema descriptions).
func LocalizeManifest(m Manifest, lang string) Manifest {
	out := m
	if m.Descriptions != nil {
		out.Description = pickText(m.Description, m.Descriptions, lang)
		out.Descriptions = nil
	}
	out.ResourceTypes = make([]ResourceType, len(m.ResourceTypes))
	for i, rt := range m.ResourceTypes {
		nrt := rt
		if rt.Descriptions != nil {
			nrt.Description = pickText(rt.Description, rt.Descriptions, lang)
			nrt.Descriptions = nil
		}
		if rt.Roles != nil {
			roles := make(map[string]Role, len(rt.Roles))
			for name, r := range rt.Roles {
				nr := r
				if r.Descriptions != nil {
					nr.Description = pickText(r.Description, r.Descriptions, lang)
					nr.Descriptions = nil
				}
				roles[name] = nr
			}
			nrt.Roles = roles
		}
		if rt.Methods != nil {
			methods := make([]Method, len(rt.Methods))
			for j, me := range rt.Methods {
				nm := me
				if me.Descriptions != nil {
					nm.Description = pickText(me.Description, me.Descriptions, lang)
					nm.Descriptions = nil
				}
				if me.ParamsSchema != nil {
					nm.ParamsSchema = LocalizeSchema(me.ParamsSchema, lang)
				}
				if me.ResultSchema != nil {
					nm.ResultSchema = LocalizeSchema(me.ResultSchema, lang)
				}
				methods[j] = nm
			}
			nrt.Methods = methods
		}
		if rt.Events != nil {
			evs := make([]EventDecl, len(rt.Events))
			for j, ev := range rt.Events {
				ne := ev
				if ev.Descriptions != nil {
					ne.Description = pickText(ev.Description, ev.Descriptions, lang)
					ne.Descriptions = nil
				}
				evs[j] = ne
			}
			nrt.Events = evs
		}
		out.ResourceTypes[i] = nrt
	}
	return out
}

// FormatL formats a localized message with args (fmt.Sprintf).
func (l L10n) Format(lang string, args ...any) string {
	s := l.Pick(lang)
	if len(args) == 0 {
		return s
	}
	return fmt.Sprintf(s, args...)
}
