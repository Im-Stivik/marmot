package qliksense

// QlikAppFields represents Qlik Sense app metadata fields.
// +marmot:metadata
type QlikAppFields struct {
	AppID            string `json:"app_id" metadata:"app_id" description:"Unique Qlik app identifier"`
	Description      string `json:"description" metadata:"description" description:"App description"`
	OwnerID          string `json:"owner_id" metadata:"owner_id" description:"Owner user identifier"`
	SpaceID          string `json:"space_id" metadata:"space_id" description:"Space the app belongs to"`
	ResourceType     string `json:"resource_type" metadata:"resource_type" description:"Qlik resource type (app, qvapp, etc.)"`
	Published        bool   `json:"published" metadata:"published" description:"Whether the app is published to a stream"`
	StreamName       string `json:"stream_name" metadata:"stream_name" description:"Published stream name"`
	ResourceUpdated  string `json:"resource_updated_at" metadata:"resource_updated_at" description:"Last resource update timestamp"`
	ResourceReload   string `json:"resource_reload_status" metadata:"resource_reload_status" description:"Last reload status"`
}

// QlikSheetFields represents Qlik Sense sheet metadata fields.
// +marmot:metadata
type QlikSheetFields struct {
	SheetID         string `json:"sheet_id" metadata:"sheet_id" description:"Engine object identifier for the sheet"`
	AppID           string `json:"app_id" metadata:"app_id" description:"Parent app identifier"`
	AppName         string `json:"app_name" metadata:"app_name" description:"Parent app name"`
	EngineObjectID  string `json:"engine_object_id" metadata:"engine_object_id" description:"QIX engine object ID"`
	ObjectType      string `json:"object_type" metadata:"object_type" description:"QRS object type"`
	Published       bool   `json:"published" metadata:"published" description:"Whether the sheet is published"`
}
