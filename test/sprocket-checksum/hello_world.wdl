version 1.3

task CalculateChecksum {
    input {
        File file_to_check
    }

    command {
        # Calculate the checksum, extract just the hash string, and write to a file
        sha256sum ~{file_to_check} | cut -d' ' -f1 > hash.txt
    }

    output {
        # Read the hash string from the file back into WDL
        String checksum = read_string("hash.txt")
    }

    requirements {
        container: "ubuntu:latest"
    }
}


workflow ChecksumWorkflow {
    input {
        File input_file
    }

    call CalculateChecksum {
        file_to_check = input_file
    }

    output {
        String file_hash = CalculateChecksum.checksum
    }
}
