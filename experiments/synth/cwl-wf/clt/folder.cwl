{
    "cwlVersion": "v1.2",
    "id": "folder",
    "class": "ExpressionTool",
    "requirements": [
        {
            "class": "InlineJavascriptRequirement"
        }
    ],
    "inputs": [
        {
            "type": [
                "File",
                "Directory",
                {
                    "type": "array",
                    "items": [
                        "File",
                        "Directory"
                    ]
                }
            ],
            "id": "item"
        },
        {
            "type": "string",
            "id": "name"
        }
    ],
    "expression": "${ if (inputs.item.class == 'Directory'){ return { 'out': { 'class': 'Directory', 'basename': inputs.name, 'listing': [inputs.item] } } }; if (inputs.item.class == 'File'){ var arr = [inputs.item]; } else { var arr = inputs.item; } return { 'out': { 'class': 'Directory', 'basename': inputs.name, 'listing': arr } } }",
    "outputs": [
        {
            "type": "Directory",
            "id": "out"
        }
    ]
}