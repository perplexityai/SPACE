use super::*;

#[test]
fn only_every_input_being_true_serves_s3_volumes() {
    const INPUTS: [Option<bool>; 3] = [None, Some(false), Some(true)];
    for sandbox_manager in INPUTS {
        for node_manager in INPUTS {
            for node_api in INPUTS {
                for device_check in INPUTS {
                    let parts = VolumeParts {
                        sandbox_manager,
                        node_manager,
                        node_api,
                        device_check,
                    };
                    let every_input_true = parts
                        == VolumeParts {
                            sandbox_manager: Some(true),
                            node_manager: Some(true),
                            node_api: Some(true),
                            device_check: Some(true),
                        };
                    assert_eq!(serves_s3_volumes(parts), every_input_true, "{parts:?}");
                }
            }
        }
    }
}
