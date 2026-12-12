{
    "cwlVersion": "v1.2",
    "id": "shell",
    "class": "CommandLineTool",
    "requirements": [
        {
            "class": "InlineJavascriptRequirement"
        },
        {
            "class": "ShellCommandRequirement"
        },
        {
            "networkAccess": true,
            "class": "NetworkAccess"
        },
        {
            "loadListing": "deep_listing",
            "class": "LoadListingRequirement"
        }
    ],
    "inputs": [
        {
            "type": "string",
            "id": "command"
        },
        {
            "type": [
                "null",
                {
                    "type": "array",
                    "items": "File"
                }
            ],
            "id": "input_files"
        },
        {
            "type": [
                "null",
                {
                    "type": "array",
                    "items": "string"
                }
            ],
            "id": "output_filenames"
        },
        {
            "type": "string",
            "id": "step_name"
        }
    ],
    "arguments": [
        {
            "position": 1,
            "valueFrom": "${\n  var cmd = inputs.command;\n  if (inputs.input_files) {\n    for (var i = 0; i < inputs.input_files.length; i++) {\n      cmd = cmd.replace(new RegExp(inputs.input_files[i].basename, 'g'), inputs.input_files[i].path);\n    }\n  }\n  cmd = cmd + \" > \" + runtime.outdir + \"/\" + inputs.step_name + \".out 2> \" + runtime.outdir\n+ \"/\" + inputs.step_name + \".err\";\n  cmd = cmd + \" ; echo '-- end of stdout for \" + inputs.step_name + \" --' >> \"\n+ runtime.outdir + \"/\" + inputs.step_name + \".out\"; \n  cmd = cmd + \" ; echo '-- end of stderr for \" + inputs.step_name + \" --' >> \"\n+ runtime.outdir + \"/\" + inputs.step_name + \".err\"; \n  return cmd;\n}\n",
            "shellQuote": false
        }
    ],
    "outputs": [
        {
            "type": "File",
            "outputBinding": {
                "glob": "$(inputs.step_name + \".out\")"
            },
            "id": "out"
        },
        {
            "type": "File",
            "outputBinding": {
                "glob": "$(inputs.step_name + \".err\")"
            },
            "id": "err"
        },
        {
            "type": {
                "type": "array",
                "items": "File"
            },
            "outputBinding": {
                "glob": "$(inputs.output_filenames)"
            },
            "id": "output_files"
        }
    ]
}