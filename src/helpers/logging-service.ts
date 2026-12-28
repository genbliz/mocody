import { randomUUID } from "node:crypto";
import fs from "node:fs";

class LoggingServiceBase {
  private canLog: boolean;

  constructor() {
    const mode = process.env.MOCODY_DEBUG_MODE || "";
    if (String(mode) === "true") {
      this.canLog = true;
    } else {
      this.canLog = false;
    }
  }

  error(error: unknown) {
    try {
      if (this.canLog) {
        console.error(error);
      }
    } catch (error) {
      //
    }
  }

  errorMust(error: unknown) {
    try {
      console.error(error);
    } catch (error) {
      //
    }
  }

  log(message: unknown, ...optionalParams: unknown[]) {
    try {
      if (this.canLog) {
        if (optionalParams?.length) {
          console.log(message, optionalParams);
        } else {
          console.log(message);
        }
      }
    } catch (error) {
      //
    }
  }

  logAsString(logData: unknown) {
    try {
      if (this.canLog) {
        console.log(typeof logData === "string" ? logData : JSON.stringify(logData, null, 2));
      }
    } catch (error) {
      //
    }
  }

  logToJsonFile(dataInput: unknown) {
    this.logToFileBase(dataInput, `.json`);
  }

  logToTextFile(dataInput: unknown) {
    this.logToFileBase(dataInput, `.txt`);
  }

  private logToFileBase(dataInput: unknown, extension: string) {
    if (this.canLog && dataInput) {
      const value01 = (() => {
        if (typeof dataInput === "object") return JSON.stringify(dataInput, null, 2);
        if (typeof dataInput === "string") return dataInput;
        return null;
      })();

      if (value01) {
        try {
          const logPath = ".logs";

          if (!fs.existsSync(logPath)) {
            fs.mkdirSync(logPath, { recursive: true });
          }
          const fPath = [
            //
            new Date().toISOString().split(":").join("_").split(".").join("_"),
            randomUUID().split("-")[0],
          ].join("__");
          fs.promises.writeFile(`${logPath}/log_temp__${fPath}${extension}`, value01).catch(() => {
            /* */
          });
        } catch (error) {
          this.error(error);
        }
      }
    }
  }
}

export const LoggingService = new LoggingServiceBase();
