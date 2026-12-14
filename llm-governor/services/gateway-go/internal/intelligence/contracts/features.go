package intelligencev1

import "fmt"

func (f *Features) Validate() error {
	if f == nil {
		return fmt.Errorf("intelligence: features must not be nil")
	}
	if f.GetFeatureSchemaVersion() == 0 {
		return fmt.Errorf("intelligence: feature_schema_version must be set")
	}
	return nil
}
