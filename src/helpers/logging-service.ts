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
}

export const LoggingService = new LoggingServiceBase();
